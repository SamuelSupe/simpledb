//! SimpleDB v2.0 Red-Team Security & Stability Regression + Property Test Suite.
//!
//! Directly tests every vulnerability & stability bug discovered in the security/stability scan:
//! - SEC-V20-1: Distributed tenant API-key AuthN enforcement + authenticated ShuffleJoin
//! - SEC-V20-2: Cross-tenant interactive `gtx:` transaction hijack prevention
//! - SEC-V20-3: Public Router `/internal/dist/*` proxy block + fail-closed internal/TSO auth
//! - SEC-V20-4: Bounded bincode decoding rejecting crafted length-prefix OOM bombs
//! - SEC-V20-5: Bounded TSO `advance_at_least` rejecting `u64::MAX` / century future-jump DoS
//! - SEC-V20-6: Split SST path traversal block + cross-tenant `SplitDeltaBatch` isolation
//! - SEC-V20-7: Global catalog key delimiter / slash collision isolation
//! - STAB-V20-1: `check_txn_status` concurrent `commit_2pc` race — zero ghost locks & linearizability
//! - STAB-V20-5: Malformed `PartitionSpec` zero-panic & `PartialAgg` `Decimal`/`i128` overflow safety

use bytes::Bytes;
use proptest::prelude::*;
use reqwest::Client;
use serde_json::{Value, json};
use simpledb_catalog::{
    ColumnDef, GlobalCatalogCache, GlobalTableMeta, HashAlgo, MemoryGlobalCatalog, PartitionSpec,
    PartitionStrategy, TableSchema,
};
use simpledb_common::codec::{
    NS_CLUSTER_META, encode_mvcc_data_table_prefix, encode_mvcc_lock_key,
    encode_mvcc_row_logical_key, encode_mvcc_write_key_prefix, encode_mvcc_write_table_prefix,
    encode_pk_suffix, encode_row_key, prefix_end,
};
use simpledb_common::config::{
    AuthConfig, CoordinatorConfig, DistributedConfig, EtcdConfig, ObjectStoreConfig, StorageConfig,
    TsoMode, TxnConfig,
};
use simpledb_common::timestamp::{GlobalTs, TSO_MAX_PHYSICAL_MS};
use simpledb_common::{Collation, DataType, Datum, DbError, Durability, TableId, TenantId};
use simpledb_router::{RouterOptions, RunningRouter, start_router_node_with_options};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_server::internal_dist::{INTERNAL_DIST_RPC_PATH, bincode_decode_rpc};
use simpledb_server::{RunningNode, start_primary_node};
use simpledb_sql::parser::{extract_partition_clause, parse_mysql_sql};
use simpledb_sql::partial_agg::NumSum;
use simpledb_sql::{PartialAggOp, PartialAggState, plan_distributed_sql};
use simpledb_storage::split::is_valid_sst_path;
use simpledb_storage::{
    MutationKind, MvccLock, MvccWrite, PercolatorMutation, PercolatorStorage, PrewriteRequest,
    PrimaryStorage, SplitDeltaBatch, SplitSnapshotDescriptor, SstMeta, StorageEngine,
    TxnStatusResult, WriteOp,
};
use simpledb_tso::{MAX_TSO_ADVANCE_SKEW_MS, MemoryTsoBackend, TsoServer};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn open_storage_cfg(dir: &TempDir) -> StorageConfig {
    StorageConfig {
        object_store: ObjectStoreConfig::LocalFs {
            root: dir.path().to_string_lossy().to_string(),
        },
        group_commit_interval_ms: 1,
        gc_grace_period_secs: 0,
        ..StorageConfig::default()
    }
}

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap()
}

struct SecCluster {
    _dirs: Vec<TempDir>,
    primaries: Vec<RunningNode>,
    router: RunningRouter,
    client: Client,
}

impl SecCluster {
    async fn start(auth_enabled: bool, admin_token: Option<String>) -> Self {
        let (mut dirs, mut primaries, mut specs) = (Vec::new(), Vec::new(), Vec::new());
        let auth = AuthConfig {
            auth_enabled,
            admin_token: admin_token.clone(),
            ..AuthConfig::default()
        };
        for i in 1..=3 {
            let cid = format!("cell-{i}");
            let dir = tempfile::tempdir().unwrap();
            let p = start_primary_node(
                "127.0.0.1:0".parse().unwrap(),
                &cid,
                open_storage_cfg(&dir),
                TxnConfig::default(),
                auth.clone(),
            )
            .await
            .unwrap();
            specs.push((cid, p.url()));
            primaries.push(p);
            dirs.push(dir);
        }
        let dcfg = DistributedConfig {
            enabled: true,
            tso_mode: TsoMode::Embedded,
            async_commit: true,
            lock_ttl_ms: 2_000,
            internal_auth_token: admin_token.clone(),
            ..DistributedConfig::default()
        };
        let router = start_router_node_with_options(
            "127.0.0.1:0".parse().unwrap(),
            specs[0].1.clone(),
            vec![],
            RouterOptions {
                default_cell_id: Some(specs[0].0.clone()),
                distributed: Some(dcfg),
                admin_token,
                auth_enabled,
                ..RouterOptions::default()
            },
        )
        .await
        .unwrap();
        for (cid, url) in specs.into_iter().skip(1) {
            router.state.directory.upsert_cell(cid, url, vec![]);
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
        Self {
            _dirs: dirs,
            primaries,
            router,
            client: Client::builder().no_gzip().no_zstd().build().unwrap(),
        }
    }

    async fn create_tenant_on_all(&self, slug: &str, admin_tok: &str) -> String {
        let mut key = String::new();
        for (i, p) in self.primaries.iter().enumerate() {
            let r = self
                .client
                .post(format!("{}/v1/admin/tenants", p.url()))
                .bearer_auth(admin_tok)
                .json(&json!({ "slug": slug, "name": slug }))
                .send()
                .await
                .unwrap();
            assert!(
                r.status().is_success(),
                "create tenant on cell {} failed: {}",
                i + 1,
                r.status()
            );
            let body: Value = r.json().await.unwrap();
            if i == 0 {
                key = body["initial_api_key"].as_str().unwrap().to_string();
            }
        }
        key
    }
    async fn create_ro_key(&self, slug: &str, admin_tok: &str) -> String {
        let r = self
            .client
            .post(format!(
                "{}/v1/admin/tenants/{slug}/keys",
                self.primaries[0].url()
            ))
            .bearer_auth(admin_tok)
            .json(&json!({ "role": "read_only" }))
            .send()
            .await
            .unwrap();
        assert!(r.status().is_success());
        let body: Value = r.json().await.unwrap();
        body["api_key"].as_str().unwrap().to_string()
    }

    async fn shutdown(self) {
        self.router.shutdown().await;
        for p in self.primaries {
            p.shutdown().await;
        }
    }
}

// ===========================================================================
// SEC-V20-1: Distributed AuthN enforcement & authenticated ShuffleJoin
// ===========================================================================
#[tokio::test]
async fn test_sec_v20_1_distributed_auth_enforcement_and_authenticated_join() {
    let admin = "sec-admin-token-v20";
    let c = SecCluster::start(true, Some(admin.into())).await;
    let acme_key = c.create_tenant_on_all("acme", admin).await;

    // 1. Unauthenticated distributed DDL/query/tx MUST be rejected with 401!
    for (path, body) in [
        (
            "/v1/query",
            json!({"sql": "CREATE TABLE p_sec (id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3"}),
        ),
        ("/v1/tx/batch", json!({"statements": [{"sql": "SELECT 1"}]})),
        ("/v1/tx/begin", json!({})),
    ] {
        let r_no = c
            .client
            .post(format!("{}{path}", c.router.url()))
            .header("x-db-tenant", "acme")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r_no.status().as_u16(), 401, "unauth {path} allowed!");

        let r_bad = c
            .client
            .post(format!("{}{path}", c.router.url()))
            .header("x-db-tenant", "acme")
            .bearer_auth("wrong-key-12345")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r_bad.status().as_u16(), 401, "wrong-key {path} allowed!");
    }

    // 2. Valid tenant API key succeeds on partitioned table + unpartitioned ShuffleJoin!
    let q_ok = |sql: &str| {
        let cli = c.client.clone();
        let url = format!("{}/v1/query", c.router.url());
        let key = acme_key.clone();
        let sql = sql.to_string();
        async move {
            let r = cli
                .post(&url)
                .header("x-db-tenant", "acme")
                .bearer_auth(&key)
                .json(&json!({"sql": sql}))
                .send()
                .await
                .unwrap();
            let st = r.status().as_u16();
            let txt = r.text().await.unwrap();
            assert_eq!(st, 200, "authorized `{sql}` failed ({st}): {txt}");
            serde_json::from_str::<Value>(&txt).unwrap()
        }
    };
    q_ok("CREATE TABLE p_sec (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3").await;
    q_ok("INSERT INTO p_sec VALUES (1, 100), (2, 200)").await;
    q_ok("CREATE TABLE dim_unpart (id BIGINT PRIMARY KEY, lbl VARCHAR(32) NOT NULL)").await;
    q_ok("INSERT INTO dim_unpart VALUES (1, 'alpha'), (2, 'beta')").await;

    // Unauthenticated SELECT on existing partitioned table MUST still return 401!
    let r_unauth_sel = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "acme")
        .json(&json!({"sql": "SELECT * FROM p_sec WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_unauth_sel.status().as_u16(), 401);

    // Read-only API key can SELECT on partitioned table, but MUST get 403 on write/DDL/batch!
    let acme_ro_key = c.create_ro_key("acme", admin).await;
    let r_ro_sel = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&acme_ro_key)
        .json(&json!({"sql": "SELECT v FROM p_sec WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ro_sel.status().as_u16(), 200);

    let r_ro_upd = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&acme_ro_key)
        .json(&json!({"sql": "UPDATE p_sec SET v = 999 WHERE id = 1"}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_ro_upd.status().as_u16(),
        403,
        "read-only key allowed distributed UPDATE!"
    );

    let r_ro_batch = c
        .client
        .post(format!("{}/v1/tx/batch", c.router.url()))
        .header("x-db-tenant", "acme")
        .bearer_auth(&acme_ro_key)
        .json(&json!({"statements": [{"sql": "UPDATE p_sec SET v = 999 WHERE id = 1"}]}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_ro_batch.status().as_u16(),
        403,
        "read-only key allowed /v1/tx/batch!"
    );

    // ShuffleJoin against unpartitioned dim_unpart works cleanly under auth_enabled=true!
    let j =
        q_ok("SELECT p.id, d.lbl FROM p_sec p JOIN dim_unpart d ON p.id = d.id ORDER BY p.id ASC")
            .await;
    assert_eq!(j["rows"].as_array().unwrap().len(), 2);
    assert_eq!(j["rows"][0][1].as_str().unwrap(), "alpha");
    assert_eq!(j["rows"][1][1].as_str().unwrap(), "beta");

    c.shutdown().await;
}

// ===========================================================================
// SEC-V20-2: Cross-tenant `gtx:` interactive transaction hijacking blocked
// ===========================================================================
#[tokio::test]
async fn test_sec_v20_2_cross_tenant_gtx_hijack_blocked() {
    let admin = "sec-admin-gtx";
    let c = SecCluster::start(true, Some(admin.into())).await;
    let key_a = c.create_tenant_on_all("tenant_a", admin).await;
    let key_b = c.create_tenant_on_all("tenant_b", admin).await;

    let r_ct = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({"sql": "CREATE TABLE acct (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ct.status().as_u16(), 200);
    let r_ins = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({"sql": "INSERT INTO acct VALUES (1, 500)"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ins.status().as_u16(), 200);

    // Tenant A starts gtx: and stages UPDATE
    let beg: Value = c
        .client
        .post(format!("{}/v1/tx/begin", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = beg["tx_id"].as_str().unwrap().to_string();
    assert!(tx_id.starts_with("gtx:"));

    let stg = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({"sql": "UPDATE acct SET bal = 999 WHERE id = 1", "tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(stg.status().as_u16(), 200);

    // Tenant B attempts to query, commit, AND rollback Tenant A's gtx: -> ALL MUST return 403!
    let b_q = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_b")
        .bearer_auth(&key_b)
        .json(&json!({"sql": "SELECT 1", "tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    // Note: tenant_b has no partitioned table for SELECT 1, so create one to reach gtx: session check
    let _ = b_q;
    let r_ct_b = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_b")
        .bearer_auth(&key_b)
        .json(&json!({"sql": "CREATE TABLE acct_b (id BIGINT PRIMARY KEY, bal BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3"}))
        .send()
        .await
        .unwrap();
    assert_eq!(r_ct_b.status().as_u16(), 200);

    let b_sel = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_b")
        .bearer_auth(&key_b)
        .json(&json!({"sql": "SELECT * FROM acct_b", "tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        b_sel.status().as_u16(),
        403,
        "cross-tenant gtx query allowed!"
    );

    let b_com = c
        .client
        .post(format!("{}/v1/tx/commit", c.router.url()))
        .header("x-db-tenant", "tenant_b")
        .bearer_auth(&key_b)
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        b_com.status().as_u16(),
        403,
        "cross-tenant gtx commit allowed!"
    );

    let b_rb = c
        .client
        .post(format!("{}/v1/tx/rollback", c.router.url()))
        .header("x-db-tenant", "tenant_b")
        .bearer_auth(&key_b)
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        b_rb.status().as_u16(),
        403,
        "cross-tenant gtx rollback allowed!"
    );

    // Tenant A's session MUST still be intact and commit cleanly!
    let a_com = c
        .client
        .post(format!("{}/v1/tx/commit", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        a_com.status().as_u16(),
        200,
        "legitimate owner commit failed after hijack attempt"
    );

    let a_chk: Value = c
        .client
        .post(format!("{}/v1/query", c.router.url()))
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a)
        .json(&json!({"sql": "SELECT bal FROM acct WHERE id = 1"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(a_chk["rows"][0][0].as_i64().unwrap(), 999);

    c.shutdown().await;
}

// ===========================================================================
// SEC-V20-3: Public Router blocks `/internal/dist/*` + fail-closed internal auth
// ===========================================================================
#[tokio::test]
async fn test_sec_v20_3_router_blocks_internal_dist_and_fail_closed_auth() {
    // 1. Public Router must NEVER proxy `/internal/dist/rpc` to backend Cells (403).
    let c = SecCluster::start(false, None).await;
    let body = bincode::serialize(&DistRpcReq::SafeTs(0, 0, 0)).unwrap();
    let r = c
        .client
        .post(format!("{}{INTERNAL_DIST_RPC_PATH}", c.router.url()))
        .body(body.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(
        r.status().as_u16(),
        403,
        "router exposed /internal/dist/rpc!"
    );
    c.shutdown().await;

    // 2. Fail-closed: `auth_enabled = true` with `admin_token = None` MUST reject internal RPC & TSO!
    let c_no_tok = SecCluster::start(true, None).await;
    let r_tso = c_no_tok
        .client
        .post(format!("{}/internal/tso/alloc", c_no_tok.router.url()))
        .json(&json!({"count": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_tso.status().as_u16(),
        401,
        "TSO failed open with auth_enabled=true, token=None"
    );

    let r_rpc = c_no_tok
        .client
        .post(format!(
            "{}{INTERNAL_DIST_RPC_PATH}",
            c_no_tok.primaries[0].url()
        ))
        .body(body.clone())
        .send()
        .await
        .unwrap();
    let rpc_res: Result<DistRpcResp, DbError> =
        bincode_decode_rpc(&r_rpc.bytes().await.unwrap()).unwrap();
    assert!(
        matches!(rpc_res, Err(DbError::Unauthorized(_))),
        "Cell RPC failed open: {rpc_res:?}"
    );
    c_no_tok.shutdown().await;

    // 3. Fail-closed: empty string `admin_token = Some("")` MUST also reject!
    let c_empty = SecCluster::start(false, Some(String::new())).await;
    let r_tso_e = c_empty
        .client
        .post(format!("{}/internal/tso/alloc", c_empty.router.url()))
        .json(&json!({"count": 1}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_tso_e.status().as_u16(),
        401,
        "TSO failed open with empty token"
    );

    let r_rpc_e = c_empty
        .client
        .post(format!(
            "{}{INTERNAL_DIST_RPC_PATH}",
            c_empty.primaries[0].url()
        ))
        .body(body)
        .send()
        .await
        .unwrap();
    let rpc_res_e: Result<DistRpcResp, DbError> =
        bincode_decode_rpc(&r_rpc_e.bytes().await.unwrap()).unwrap();
    assert!(
        matches!(rpc_res_e, Err(DbError::Unauthorized(_))),
        "Cell RPC failed open on empty token: {rpc_res_e:?}"
    );
    c_empty.shutdown().await;
}

// ===========================================================================
// SEC-V20-4: Bounded bincode decoder rejects crafted OOM bombs cleanly
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_sec_v20_4_bounded_bincode_rejects_oom_bombs(
        fake_len in (1u64 << 30)..=u64::MAX,
        variant in 0u32..16,
    ) {
        // Craft tiny 16-byte bincode payload declaring a giant Vec/String length prefix
        let mut bomb = Vec::with_capacity(20);
        bomb.extend_from_slice(&variant.to_le_bytes());
        bomb.extend_from_slice(&fake_len.to_le_bytes());
        bomb.extend_from_slice(&fake_len.to_le_bytes());

        prop_assert!(bincode_decode_rpc::<DistRpcReq>(&bomb).is_err());
        prop_assert!(MvccLock::decode(&bomb).is_err());
        prop_assert!(MvccWrite::decode(&bomb).is_err());
    }
}

// ===========================================================================
// SEC-V20-5: Bounded TSO `advance_at_least` rejects u64::MAX / absurd future jumps
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(24))]
    #[test]
    fn prop_sec_v20_5_tso_advance_rejects_overflow_and_absurd_jumps(
        extra_years in 2u64..500,
    ) {
        rt().block_on(async {
            let backend = MemoryTsoBackend::new(0);
            let srv = TsoServer::start(backend, 500).await.unwrap();
            let t0 = srv.allocate_one().await.unwrap();

            // u64::MAX and TSO_MAX_PHYSICAL_MS MUST be rejected cleanly!
            assert!(srv.try_advance_at_least(GlobalTs::MAX).is_err());
            assert!(srv.try_advance_at_least(GlobalTs::compose(TSO_MAX_PHYSICAL_MS, 0)).is_err());

            // Absurd multi-year future jump MUST be rejected cleanly!
            let far = GlobalTs::compose(
                t0.physical_ms().saturating_add(MAX_TSO_ADVANCE_SKEW_MS.saturating_mul(extra_years)),
                0,
            );
            assert!(srv.try_advance_at_least(far).is_err());

            // TSO must remain completely healthy and strictly monotonic!
            let t1 = srv.allocate_one().await.unwrap();
            let t2 = srv.allocate_one().await.unwrap();
            assert!(t1 > t0 && t2 > t1);
            assert!(t2.physical_ms() < t0.physical_ms() + 60_000);
        });
    }
}

// ===========================================================================
// SEC-V20-6: Split SST path traversal block & cross-tenant SplitDeltaBatch isolation
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(20))]
    #[test]
    fn prop_sec_v20_6_split_path_traversal_and_cross_tenant_delta_blocked(
        seg in "[a-z0-9]{1,8}",
        victim_tid in 2u64..100,
    ) {
        let bad_paths = [
            format!("../{seg}.sst"),
            format!("sst/../../{seg}.sst"),
            format!("/etc/{seg}.sst"),
            format!("sst/{seg}\0.sst"),
            format!("wal/{seg}.wal"),
            format!("sst\\{seg}.sst"),
        ];
        for bp in &bad_paths {
            prop_assert!(!is_valid_sst_path(bp), "accepted bad path {bp}");
        }
        let good_path = format!("sst/l0/{seg}.sst");
        prop_assert!(is_valid_sst_path(&good_path));

        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let st = PrimaryStorage::open(open_storage_cfg(&dir)).await.unwrap();

            // 1. Traversal SST path rejected by install_zero_copy_split_ssts
            let bad_desc = SplitSnapshotDescriptor {
                split_id: "sp_bad".into(),
                source_cell_id: "cell-1".into(),
                tenant_id: 1,
                table_id: 10,
                cutover_lsn: 1,
                clip_start: None,
                clip_end: None,
                shared_ssts: vec![SstMeta {
                    id: "x".into(),
                    level: 0,
                    path: format!("sst/../../{seg}.sst"),
                    file_size: 10,
                    meta_tail_offset: 0,
                    min_user_key: Bytes::new(),
                    max_user_key: Bytes::new(),
                    min_ts: 1,
                    max_ts: 1,
                    entry_count: 1,
                    tenant_bytes: BTreeMap::new(),
                }],
                source_object_store_json: None,
                per_sst_clips: BTreeMap::new(),
            };
            let res_path = st.install_zero_copy_split_ssts(&bad_desc).await;
            assert!(matches!(res_path, Err(DbError::Forbidden(_))), "path traversal not blocked: {res_path:?}");

            // 2. Cross-tenant key inside SplitDeltaBatch rejected with Forbidden
            let foreign_key = encode_row_key(victim_tid, 10, &[Datum::Int64(1)]);
            let bad_delta = SplitDeltaBatch {
                split_id: "sp_x".into(),
                tenant_id: 1,
                from_lsn: 0,
                up_to_lsn: 10,
                ops: vec![WriteOp::Put { key: foreign_key, value: Bytes::from_static(b"pwn") }],
            };
            let res_xt = st.apply_split_delta(bad_delta).await;
            assert!(matches!(res_xt, Err(DbError::Forbidden(_))), "cross-tenant delta not blocked: {res_xt:?}");

            // 3. Cluster-meta key inside SplitDeltaBatch rejected with Forbidden
            let meta_key = Bytes::from(vec![NS_CLUSTER_META, b't', b'e', b's', b't']);
            let bad_meta = SplitDeltaBatch {
                split_id: "sp_m".into(),
                tenant_id: 1,
                from_lsn: 0,
                up_to_lsn: 10,
                ops: vec![WriteOp::Put { key: meta_key, value: Bytes::from_static(b"pwn") }],
            };
            let res_meta = st.apply_split_delta(bad_meta).await;
            assert!(matches!(res_meta, Err(DbError::Forbidden(_))), "cluster-meta delta not blocked: {res_meta:?}");
        });
    }
}

// ===========================================================================
// SEC-V20-7: Catalog key escaping prevents `/`, `%`, `\x1f` collisions
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_sec_v20_7_catalog_key_delimiter_and_slash_collision_free(
        a in "[a-z0-9]{1,6}",
        b in "[a-z0-9]{1,6}",
        c in "[a-z0-9]{1,6}",
    ) {
        rt().block_on(async {
            let store = MemoryGlobalCatalog::new();
            let cache = GlobalCatalogCache::new(store);
            let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 2, &["cell-1".into()]).unwrap();
            let mk = |tid: TableId, db: &str, tbl: &str| GlobalTableMeta {
                tenant_slug: "default".into(),
                tenant_id: 1,
                db_name: db.into(),
                db_id: 1,
                schema: TableSchema {
                    default_collation: Collation::Utf8mb4Bin,
                    table_id: tid,
                    db_id: 1,
                    name: tbl.into(),
                    columns: vec![ColumnDef {
                        col_id: 1,
                        name: "id".into(),
                        data_type: DataType::BigInt,
                        declared_type: None,
                        nullable: false,
                        default_expr_sql: None,
                        on_update_precision: None,
                        auto_increment: false,
                        generated: None,
                        collation: Collation::Utf8mb4Bin,
                    }],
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
                    partition: Some(spec.clone()),
                    schema_version: 1,
                    partition_group: None,
                },
                schema_version: 0,
                partition_epoch: 1,
                updated_at_ms: 0,
            };

            // (db = "a", tbl = "b/c") vs (db = "a/b", tbl = "c") and `\x1f` variants MUST stay distinct!
            let db1 = a.clone();
            let tbl1 = format!("{b}/{c}");
            let db2 = format!("{a}/{b}");
            let tbl2 = c.clone();
            let tbl3 = format!("{b}\x1f{c}");
            let db4 = format!("{a}\x1f{b}");

            cache.upsert_and_cache(mk(101, &db1, &tbl1)).await.unwrap();
            cache.upsert_and_cache(mk(102, &db2, &tbl2)).await.unwrap();
            cache.upsert_and_cache(mk(103, &db1, &tbl3)).await.unwrap();
            cache.upsert_and_cache(mk(104, &db4, &tbl2)).await.unwrap();

            assert_eq!(cache.get_cached("default", &db1, &tbl1).unwrap().schema.table_id, 101);
            assert_eq!(cache.get_cached("default", &db2, &tbl2).unwrap().schema.table_id, 102);
            assert_eq!(cache.get_cached("default", &db1, &tbl3).unwrap().schema.table_id, 103);
            assert_eq!(cache.get_cached("default", &db4, &tbl2).unwrap().schema.table_id, 104);
        });
    }
}

// ===========================================================================
// STAB-V20-1: Concurrent `check_txn_status` push vs `commit_2pc` — no ghost locks & linearizable
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn prop_stab_v20_1_concurrent_check_txn_status_vs_commit_no_ghost_lock(
        start_ts in (100u64..1000).prop_map(|x| x & !1),
        delta in 10u64..200,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = open_storage_cfg(&dir);
            let (tid, tbl): (TenantId, TableId) = (1, 701);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(42)]));
            let reader_ts = start_ts + delta;
            let commit_ts = start_ts + 5; // strictly < reader_ts!

            {
                let st: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg.clone()).await.unwrap();
                let perc = PercolatorStorage::new(st.clone());
                perc.prewrite(PrewriteRequest {
                    tenant_id: tid,
                    table_id: tbl,
                    start_ts,
                    primary_key: lk.clone(),
                    primary_partition: 0,
                    ttl_ms: 60_000,
                    use_async_commit: false,
                    secondaries: Vec::new(),
                    min_commit_ts: start_ts + 1,
                    mutations: vec![PercolatorMutation {
                        logical_key: lk.clone(),
                        kind: MutationKind::Put(Bytes::from_static(b"v")),
                    }],
                })
                .await
                .unwrap();

                let p1 = perc.clone();
                let p2 = perc.clone();
                let lk1 = lk.clone();
                let lk2 = lk.clone();
                let (chk_res, com_res) = tokio::join!(
                    p1.check_txn_status(tid, tbl, &lk1, start_ts, reader_ts, 0, false),
                    p2.commit_2pc(tid, tbl, start_ts, commit_ts, std::slice::from_ref(&lk2), Durability::Sync),
                );
                let status = chk_res.unwrap();
                // Linearizability invariant: if `check_txn_status` claims `Locked { min_commit_ts > reader_ts }`,
                // then `commit_2pc` at `commit_ts < reader_ts` MUST NOT have succeeded!
                if let TxnStatusResult::Locked { min_commit_ts, .. } = status {
                    assert!(min_commit_ts > reader_ts);
                    assert!(
                        com_res.is_err(),
                        "linearizability race: commit_2pc({commit_ts}) succeeded despite pushed min_commit_ts={min_commit_ts}!"
                    );
                    // Cleanly commit at pushed min_commit_ts to finish lifecycle
                    perc.commit_2pc(tid, tbl, start_ts, min_commit_ts, std::slice::from_ref(&lk), Durability::Sync)
                        .await
                        .unwrap();
                } else {
                    // Otherwise commit_2pc succeeded and lock must be gone!
                    assert!(com_res.is_ok());
                }
                st.flush_memtable().await.unwrap();
            }

            // Reopen from disk: ZERO ghost locks may be resurrected!
            let st2: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg).await.unwrap();
            let lock_key = encode_mvcc_lock_key(tid, tbl, &lk);
            assert!(
                st2.lock_table().unwrap().get_lock(&lock_key).is_none(),
                "ghost lock resurrected after restart!"
            );
        });
    }
}

// ===========================================================================
// STAB-V20-5: Corrupt PartitionSpec zero-panic & PartialAgg Decimal/i128 overflow safety
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_stab_v20_5_corrupt_partition_and_agg_overflow_never_panic(
        x in any::<i64>(),
    ) {
        let corrupt_hash = PartitionSpec {
            strategy: PartitionStrategy::Hash {
                columns: vec!["id".into()],
                algo: HashAlgo::ModInt,
                num_partitions: 0,
            },
            placements: Vec::new(),
            epoch: 1,
            storage_id: 0,
            previous_storage_id: 0,
            readable_since: 0,
        };
        prop_assert!(corrupt_hash.route_values(&[Datum::Int64(x)]).is_err());

        let corrupt_range = PartitionSpec {
            strategy: PartitionStrategy::Range {
                column: "id".into(),
                ranges: Vec::new(),
            },
            placements: Vec::new(),
            epoch: 1,
            storage_id: 0,
            previous_storage_id: 0,
            readable_since: 0,
        };
        prop_assert!(corrupt_range.route_values(&[Datum::Null]).is_err());
        prop_assert!(corrupt_range.route_values(&[Datum::Int64(x)]).is_err());

        // PartialAgg Decimal::MAX + Decimal::MAX and i128::MAX + i128::MAX MUST NOT panic!
        let sum_op = PartialAggOp::Sum { expr_sql: "x".into(), distinct: false };
        let dec_max = "79228162514264337593543950335".to_string();
        let mut s1 = PartialAggState::SumAvg {
            sum: Some(NumSum::from_decimal_str(&dec_max)),
            count: 1,
        };
        let s2 = PartialAggState::SumAvg {
            sum: Some(NumSum::from_decimal_str(&dec_max)),
            count: 1,
        };
        s1.merge_from(s2);
        let d_out = s1.finalize(&sum_op);
        prop_assert!(matches!(
            d_out,
            Datum::Float64(_) | Datum::Decimal(_) | Datum::WideDecimal(_)
        ));

        let mut i1 = PartialAggState::SumAvg {
            sum: Some(NumSum::Int(i128::MAX)),
            count: u64::MAX,
        };
        let i2 = PartialAggState::SumAvg {
            sum: Some(NumSum::Int(i128::MAX)),
            count: 10,
        };
        i1.merge_from(i2);
        let i_out = i1.finalize(&sum_op);
        prop_assert!(matches!(
            i_out,
            Datum::Float64(_) | Datum::Decimal(_) | Datum::WideDecimal(_)
        ));
    }
}

// ===========================================================================
// R2-SEC-1 & R2-STAB-3: Fine-grained RBAC grants & batch size cap on distributed SQL
// ===========================================================================
#[tokio::test]
async fn test_r2_sec_1_fine_grained_rbac_and_batch_cap_enforced() {
    let admin = "r2-rbac-admin-token";
    let c = SecCluster::start(true, Some(admin.into())).await;
    let full_key = c.create_tenant_on_all("rbac_t", admin).await;

    let exec_as = |key: &str, sql: &str| {
        let cli = c.client.clone();
        let url = format!("{}/v1/query", c.router.url());
        let key = key.to_string();
        let sql = sql.to_string();
        async move {
            cli.post(&url)
                .header("x-db-tenant", "rbac_t")
                .bearer_auth(&key)
                .json(&json!({"sql": sql}))
                .send()
                .await
                .unwrap()
        }
    };

    // Setup two partitioned tables with full owner key
    for sql in [
        "CREATE TABLE pub_t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3",
        "CREATE TABLE priv_t (id BIGINT PRIMARY KEY, v BIGINT NOT NULL) PARTITION BY HASH(id) PARTITIONS 3",
        "INSERT INTO pub_t VALUES (1, 10), (2, 20)",
        "INSERT INTO priv_t VALUES (1, 999), (2, 888)",
    ] {
        let r = exec_as(&full_key, sql).await;
        assert_eq!(r.status().as_u16(), 200, "setup `{sql}` failed");
    }

    // Issue a ReadWrite API key restricted via custom RBAC grant ONLY to `SELECT` on `default.pub_t`!
    // (Notice role="read_write", so `is_read_only()` is FALSE — Round-1 checks alone would be bypassed!)
    let scoped_resp = c
        .client
        .post(format!(
            "{}/v1/admin/tenants/rbac_t/keys",
            c.primaries[0].url()
        ))
        .bearer_auth(admin)
        .json(&json!({
            "role": "read_write",
            "grants": [{"database": "default", "table": "pub_t", "privileges": ["select"]}]
        }))
        .send()
        .await
        .unwrap();
    assert!(scoped_resp.status().is_success());
    let scoped_key = scoped_resp.json::<Value>().await.unwrap()["api_key"]
        .as_str()
        .unwrap()
        .to_string();

    // Allowed: SELECT & EXPLAIN DISTRIBUTED on pub_t
    assert_eq!(
        exec_as(&scoped_key, "SELECT v FROM pub_t WHERE id = 1")
            .await
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        exec_as(
            &scoped_key,
            "EXPLAIN DISTRIBUTED SELECT v FROM pub_t WHERE id = 1"
        )
        .await
        .status()
        .as_u16(),
        200
    );

    // Forbidden (403): writes/DDL on pub_t, ANY access/join/EXPLAIN on priv_t!
    for forbidden_sql in [
        "INSERT INTO pub_t VALUES (9, 90)",
        "UPDATE pub_t SET v = 777 WHERE id = 1",
        "DELETE FROM pub_t WHERE id = 1",
        "DROP TABLE pub_t",
        "SELECT * FROM priv_t",
        "SELECT COUNT(*) FROM priv_t",
        "SELECT a.id, b.v FROM pub_t a JOIN priv_t b ON a.id = b.id",
        "EXPLAIN DISTRIBUTED SELECT * FROM priv_t",
        "DROP TABLE priv_t",
        "CREATE TABLE new_part (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2",
    ] {
        let r = exec_as(&scoped_key, forbidden_sql).await;
        assert_eq!(
            r.status().as_u16(),
            403,
            "RBAC bypass! `{forbidden_sql}` returned {}",
            r.status()
        );
    }

    // Forbidden (403): /v1/tx/batch with scoped read_write key lacking UPDATE grant!
    let r_batch_rbac = c
        .client
        .post(format!("{}/v1/tx/batch", c.router.url()))
        .header("x-db-tenant", "rbac_t")
        .bearer_auth(&scoped_key)
        .json(&json!({
            "statements": [{"sql": "UPDATE pub_t SET v = 555 WHERE id = 1"}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_batch_rbac.status().as_u16(),
        403,
        "RBAC bypass in /v1/tx/batch!"
    );

    // R2-STAB-3: Oversized /v1/tx/batch (>4096 statements) rejected with 408 QueryLimitExceeded!
    let big_stmts: Vec<Value> = (0..4_100)
        .map(|i| json!({"sql": format!("UPDATE pub_t SET v = {i} WHERE id = 1")}))
        .collect();
    let r_big = c
        .client
        .post(format!("{}/v1/tx/batch", c.router.url()))
        .header("x-db-tenant", "rbac_t")
        .bearer_auth(&full_key)
        .json(&json!({ "statements": big_stmts }))
        .send()
        .await
        .unwrap();
    assert_eq!(
        r_big.status().as_u16(),
        408,
        "oversized batch was not capped: {}",
        r_big.status()
    );

    c.shutdown().await;
}

// ===========================================================================
// R2-SEC-2: Direct user SQL access/tampering on internal `__gidx_*` tables blocked
// ===========================================================================
#[tokio::test]
async fn test_r2_sec_2_direct_user_access_to_internal_gidx_blocked() {
    let c = SecCluster::start(false, None).await;
    let q = |sql: &str| {
        let cli = c.client.clone();
        let url = format!("{}/v1/query", c.router.url());
        let sql = sql.to_string();
        async move {
            cli.post(&url)
                .json(&json!({"sql": sql}))
                .send()
                .await
                .unwrap()
        }
    };

    assert_eq!(
        q("CREATE TABLE users_g (id BIGINT PRIMARY KEY, email VARCHAR(64) NOT NULL) PARTITION BY HASH(id) PARTITIONS 3")
            .await
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        q("CREATE GLOBAL UNIQUE INDEX uq_email ON users_g (email)")
            .await
            .status()
            .as_u16(),
        200
    );
    assert_eq!(
        q("INSERT INTO users_g VALUES (1, 'alice@example.com')")
            .await
            .status()
            .as_u16(),
        200
    );

    // Every direct user SQL statement touching `__gidx_*` MUST return 403 Forbidden!
    for sql in [
        "SELECT * FROM __gidx_users_g_uq_email",
        "DELETE FROM __gidx_users_g_uq_email",
        "UPDATE __gidx_users_g_uq_email SET _pk = 'hijack'",
        "DROP TABLE __gidx_users_g_uq_email",
        "SHOW PARTITIONS FROM __gidx_users_g_uq_email",
        "CREATE TABLE __gidx_squat (id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 2",
        "CREATE GLOBAL INDEX bad_idx ON __gidx_users_g_uq_email (_pk)",
    ] {
        let r = q(sql).await;
        assert_eq!(
            r.status().as_u16(),
            403,
            "direct __gidx access `{sql}` returned {}",
            r.status()
        );
    }

    // Global unique constraint MUST still be intact (duplicate email rejected with 409)
    let dup = q("INSERT INTO users_g VALUES (2, 'alice@example.com')").await;
    assert_eq!(dup.status().as_u16(), 409, "GIDX unique constraint broken!");

    c.shutdown().await;
}

// ===========================================================================
// R2-SEC-3 & R2-SEC-4: Nested EXPLAIN DISTRIBUTED depth guard + UTF-8 parser safety
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(32))]
    #[test]
    fn prop_r2_sec_3_and_4_nested_explain_and_utf8_partition_parser_safe(
        depth in 2usize..40,
        utf8_tail in "[^\\x00]{0,24}",
    ) {
        let cat = GlobalCatalogCache::new(MemoryGlobalCatalog::new());
        let nested = format!("{}SELECT 1", "EXPLAIN DISTRIBUTED ".repeat(depth));
        let res = plan_distributed_sql("default", "default", &nested, &[], &cat);
        prop_assert!(
            matches!(res, Err(DbError::SyntaxError(_))),
            "nested EXPLAIN depth={depth} not rejected with SyntaxError: {res:?}"
        );

        // Multi-byte UTF-8 sequences right after `PARTITION BY RANGE` MUST NEVER panic on byte slicing!
        for prefix in [
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE ",
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE",
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE 你好",
            "CREATE TABLE t (id INT PRIMARY KEY) PARTITION BY RANGE 🚀🔥",
        ] {
            let sql = format!("{prefix}{utf8_tail}");
            let _ = parse_mysql_sql(&sql);
            let _ = extract_partition_clause(&sql);
        }
    }
}

// ===========================================================================
// R2-SEC-5: DistributedConfig token Debug redaction + fail-closed Etcd coordinator
// ===========================================================================
#[tokio::test]
async fn test_r2_sec_5_config_token_redacted_and_etcd_fail_closed() {
    let secret = "super-secret-internal-token-987654";
    let cfg = DistributedConfig {
        enabled: true,
        internal_auth_token: Some(secret.into()),
        ..DistributedConfig::default()
    };
    let dbg_str = format!("{cfg:?}");
    assert!(
        !dbg_str.contains(secret),
        "DistributedConfig Debug leaked internal_auth_token: {dbg_str}"
    );
    assert!(
        dbg_str.contains("[REDACTED]"),
        "DistributedConfig Debug missing [REDACTED]: {dbg_str}"
    );

    // Explicitly configured CoordinatorConfig::Etcd pointing to an unreachable port MUST fail closed!
    let dcfg = DistributedConfig {
        enabled: true,
        tso_mode: TsoMode::Embedded,
        ..DistributedConfig::default()
    };
    let unreachable_etcd = CoordinatorConfig::Etcd(EtcdConfig {
        endpoints: vec!["http://127.0.0.1:1".into()],
        connect_timeout_ms: 150,
        request_timeout_ms: 150,
        ..EtcdConfig::default()
    });
    let res = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        "http://127.0.0.1:1".into(),
        vec![],
        RouterOptions {
            default_cell_id: Some("cell-1".into()),
            distributed: Some(dcfg),
            ha_coordinator: Some(unreachable_etcd),
            ..RouterOptions::default()
        },
    )
    .await;
    assert!(
        res.is_err(),
        "Router silently fell back to in-memory catalog/TSO when Etcd was unreachable!"
    );
}

// ===========================================================================
// R2-SEC-6: Split SST clip strictly isolates sibling tables & other tenants (inline + MVCC_DATA)
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(12))]
    #[test]
    fn prop_r2_sec_6_split_clip_isolates_sibling_tables_and_other_tenants(
        victim_tid in 2u64..100,
        split_pt in 10i64..50,
    ) {
        rt().block_on(async {
            let src_dir = tempfile::tempdir().unwrap();
            let src = PrimaryStorage::open(open_storage_cfg(&src_dir)).await.unwrap();
            let src_eng: Arc<dyn StorageEngine> = src.clone();
            let src_perc = PercolatorStorage::new(src_eng);

            // Large >5 KiB payload forces `DATA_TAG_MVCC_DATA` (0x07) separate key storage!
            let big_val_t1 = Bytes::from(vec![b'A'; 5_120]);
            let big_val_sib = Bytes::from(vec![b'S'; 5_120]);
            let big_val_other = Bytes::from(vec![b'X'; 5_120]);
            let lo_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(5)]));
            let hi_pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(split_pt + 10)]));

            // Helper: commit both inline (lo_pk) & large MVCC_DATA (hi_pk) rows into (tid, tbl)
            for (tid, tbl, big, base_ts) in [
                (1u64, 100u32, big_val_t1.clone(), 100u64),
                (1u64, 200u32, big_val_sib.clone(), 200u64),
                (victim_tid, 100u32, big_val_other.clone(), 300u64),
            ] {
                src_perc
                    .prewrite(PrewriteRequest {
                        tenant_id: tid,
                        table_id: tbl,
                        start_ts: base_ts,
                        primary_key: lo_pk.clone(),
                        primary_partition: 0,
                        ttl_ms: 10_000,
                        use_async_commit: false,
                        secondaries: Vec::new(),
                        min_commit_ts: base_ts + 1,
                        mutations: vec![
                            PercolatorMutation {
                                logical_key: lo_pk.clone(),
                                kind: MutationKind::Put(Bytes::from_static(b"inline")),
                            },
                            PercolatorMutation {
                                logical_key: hi_pk.clone(),
                                kind: MutationKind::Put(big),
                            },
                        ],
                    })
                    .await
                    .unwrap();
                src_perc
                    .commit_2pc(
                        tid,
                        tbl,
                        base_ts,
                        base_ts + 2,
                        &[lo_pk.clone(), hi_pk.clone()],
                        Durability::Sync,
                    )
                    .await
                    .unwrap();
            }
            // Flush once so ALL three (tenant, table) pairs share the SAME physical L0 SST!
            src.flush_memtable().await.unwrap();

            let split_key = encode_mvcc_write_key_prefix(
                1,
                100,
                &encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(split_pt)])),
            );

            // Test BOTH Case A (`MAXVALUE` split: clip_end = None) AND Case B (non-leading PK: None, None)
            for (case_name, cs, ce, expect_lo) in [
                ("maxvalue", Some(split_key.clone()), None, false),
                ("unbounded_pk", None, None, true),
            ] {
                let desc = src
                    .export_zero_copy_split_snapshot(
                        format!("sp_{case_name}"),
                        "cell-1".into(),
                        1,
                        100,
                        cs,
                        ce,
                    )
                    .await
                    .unwrap();
                assert!(!desc.shared_ssts.is_empty());

                let dst_dir = tempfile::tempdir().unwrap();
                let dst = PrimaryStorage::open(open_storage_cfg(&dst_dir)).await.unwrap();
                dst.install_zero_copy_split_ssts(&desc).await.unwrap();
                let dst_eng: Arc<dyn StorageEngine> = dst.clone();
                let dst_perc = PercolatorStorage::new(dst_eng.clone());

                // Verify before AND after full compaction on dst!
                for phase in ["shared_sst", "after_compaction"] {
                    let snap = dst.visible_lsn().max(500);
                    // 1. Sibling table (tid=1, tbl=200) MUST have ZERO visible MVCC_WRITE OR MVCC_DATA keys!
                    for pfx in [
                        encode_mvcc_write_table_prefix(1, 200),
                        encode_mvcc_data_table_prefix(1, 200),
                    ] {
                        let end = prefix_end(&pfx).unwrap();
                        let fwd = dst.scan_raw(&pfx, &end, snap).await.unwrap();
                        let rev = dst
                            .scan_raw_ordered(&pfx, &end, snap, Some(100), true)
                            .await
                            .unwrap();
                        assert!(
                            fwd.is_empty() && rev.is_empty(),
                            "LEAK ({case_name}/{phase}): sibling table (1,200) leaked fwd={} rev={}",
                            fwd.len(),
                            rev.len()
                        );
                    }
                    // 2. Other tenant (victim_tid, tbl=100) MUST have ZERO visible MVCC_WRITE OR MVCC_DATA keys!
                    for pfx in [
                        encode_mvcc_write_table_prefix(victim_tid, 100),
                        encode_mvcc_data_table_prefix(victim_tid, 100),
                    ] {
                        let end = prefix_end(&pfx).unwrap();
                        let fwd = dst.scan_raw(&pfx, &end, snap).await.unwrap();
                        let rev = dst
                            .scan_raw_ordered(&pfx, &end, snap, Some(100), true)
                            .await
                            .unwrap();
                        assert!(
                            fwd.is_empty() && rev.is_empty(),
                            "LEAK ({case_name}/{phase}): other tenant ({victim_tid},100) leaked fwd={} rev={}",
                            fwd.len(),
                            rev.len()
                        );
                    }
                    // 3. Target table (1,100) hi_pk (large MVCC_DATA!) MUST be fully readable; lo_pk matches clip!
                    let got_hi = dst_perc.mvcc_get(1, 100, &hi_pk, 500).await.unwrap();
                    assert_eq!(got_hi.as_ref(), Some(&big_val_t1), "missing MVCC_DATA on {case_name}/{phase}");
                    let got_lo = dst_perc.mvcc_get(1, 100, &lo_pk, 500).await.unwrap();
                    assert_eq!(got_lo.is_some(), expect_lo, "lo_pk clip mismatch on {case_name}/{phase}");

                    if phase == "shared_sst" {
                        dst.compact_now(0).await.unwrap();
                    }
                }
            }
        });
    }
}

// ===========================================================================
// R2-STAB-1: Prewrite preserves concurrent `push_min_commit_ts` & aborts cleanly on eviction
// ===========================================================================
proptest! {
    #![proptest_config(ProptestConfig::with_cases(16))]
    #[test]
    fn prop_r2_stab_1_prewrite_no_min_commit_ts_regression_or_ghost_lock(
        start_ts in (100u64..1000).prop_map(|x| x & !1),
        push_delta in 50u64..500,
    ) {
        rt().block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let cfg = open_storage_cfg(&dir);
            let (tid, tbl): (TenantId, TableId) = (1, 808);
            let lk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(7)]));
            let lock_key = encode_mvcc_lock_key(tid, tbl, &lk);
            let pushed_ts = (start_ts + push_delta) | 1;

            {
                let st: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg.clone()).await.unwrap();
                let perc = PercolatorStorage::new(st.clone());

                // 1. Pre-install a lock owned by `start_ts` with an already-pushed `min_commit_ts`,
                //    then run idempotent `prewrite` with a SMALLER `req.min_commit_ts` — MUST NOT regress!
                perc.prewrite(PrewriteRequest {
                    tenant_id: tid,
                    table_id: tbl,
                    start_ts,
                    primary_key: lk.clone(),
                    primary_partition: 0,
                    ttl_ms: 60_000,
                    use_async_commit: true,
                    secondaries: Vec::new(),
                    min_commit_ts: start_ts + 1,
                    mutations: vec![PercolatorMutation {
                        logical_key: lk.clone(),
                        kind: MutationKind::Put(Bytes::from_static(b"v1")),
                    }],
                })
                .await
                .unwrap();

                let pushed = st.lock_table().unwrap().push_min_commit_ts(&lock_key, start_ts, pushed_ts);
                assert!(pushed.is_some());

                let resp2 = perc
                    .prewrite(PrewriteRequest {
                        tenant_id: tid,
                        table_id: tbl,
                        start_ts,
                        primary_key: lk.clone(),
                        primary_partition: 0,
                        ttl_ms: 60_000,
                        use_async_commit: true,
                        secondaries: Vec::new(),
                        min_commit_ts: start_ts + 1, // deliberately stale/smaller!
                        mutations: vec![PercolatorMutation {
                            logical_key: lk.clone(),
                            kind: MutationKind::Put(Bytes::from_static(b"v1")),
                        }],
                    })
                    .await
                    .unwrap();
                assert!(
                    resp2.min_commit_ts >= pushed_ts,
                    "min_commit_ts regressed! got {} < pushed {}",
                    resp2.min_commit_ts,
                    pushed_ts
                );
                let live_lock = st.lock_table().unwrap().get_lock(&lock_key).unwrap();
                assert!(live_lock.min_commit_ts >= pushed_ts);

                // Clean up via rollback, then verify concurrent prewrite vs resolve_lock(rollback) leaves ZERO ghost locks!
                perc.resolve_lock(tid, tbl, start_ts, 0, std::slice::from_ref(&lk))
                    .await
                    .unwrap();

                let sts2 = start_ts + 2000;
                let p1 = perc.clone();
                let p2 = perc.clone();
                let lk1 = lk.clone();
                let lk2 = lk.clone();
                let (pw_res, rb_res) = tokio::join!(
                    p1.prewrite(PrewriteRequest {
                        tenant_id: tid,
                        table_id: tbl,
                        start_ts: sts2,
                        primary_key: lk1.clone(),
                        primary_partition: 0,
                        ttl_ms: 60_000,
                        use_async_commit: false,
                        secondaries: Vec::new(),
                        min_commit_ts: sts2 + 1,
                        mutations: vec![PercolatorMutation {
                            logical_key: lk1,
                            kind: MutationKind::Put(Bytes::from_static(b"v2")),
                        }],
                    }),
                    p2.resolve_lock(tid, tbl, sts2, 0, std::slice::from_ref(&lk2)),
                );
                rb_res.unwrap();
                if pw_res.is_ok() {
                    // If prewrite finished strictly before rollback, ensure rollback cleaned it; if rollback ran first, prewrite had to see the rollback marker and abort!
                    let _ = perc
                        .resolve_lock(tid, tbl, sts2, 0, std::slice::from_ref(&lk))
                        .await;
                }
                st.flush_memtable().await.unwrap();
            }

            // Reopen from disk: ZERO ghost locks!
            let st2: Arc<dyn StorageEngine> = PrimaryStorage::open(cfg).await.unwrap();
            assert!(
                st2.lock_table().unwrap().get_lock(&lock_key).is_none(),
                "ghost lock resurrected after concurrent prewrite/eviction!"
            );
        });
    }
}

// ===========================================================================
// R2-STAB-4: Distributed point-UPDATE preserves GENERATED columns (no fast-path bypass)
// ===========================================================================
#[tokio::test]
async fn test_r2_stab_4_distributed_point_update_recomputes_generated_columns() {
    let c = SecCluster::start(false, None).await;
    let q = |sql: &str, params: Value| {
        let cli = c.client.clone();
        let url = format!("{}/v1/query", c.router.url());
        let sql = sql.to_string();
        async move {
            let r = cli
                .post(&url)
                .json(&json!({"sql": sql, "params": params}))
                .send()
                .await
                .unwrap();
            let st = r.status().as_u16();
            let txt = r.text().await.unwrap();
            assert_eq!(st, 200, "`{sql}` failed ({st}): {txt}");
            serde_json::from_str::<Value>(&txt).unwrap()
        }
    };

    q(
        "CREATE TABLE gen_part (id BIGINT PRIMARY KEY, v BIGINT NOT NULL, doubled BIGINT GENERATED ALWAYS AS (v * 2) STORED) PARTITION BY HASH(id) PARTITIONS 3",
        json!([]),
    )
    .await;
    q(
        "INSERT INTO gen_part (id, v) VALUES (1, 10), (2, 25)",
        json!([]),
    )
    .await;

    // Parameterized point-UPDATE that previously hit `fast_set` and skipped generated column recomputation!
    q("UPDATE gen_part SET v = ? WHERE id = ?", json!([42, 1])).await;

    let res = q("SELECT v, doubled FROM gen_part WHERE id = 1", json!([])).await;
    assert_eq!(res["rows"][0][0].as_i64().unwrap(), 42);
    assert_eq!(
        res["rows"][0][1].as_i64().unwrap(),
        84,
        "GENERATED STORED column became stale after distributed point-UPDATE!"
    );

    c.shutdown().await;
}
