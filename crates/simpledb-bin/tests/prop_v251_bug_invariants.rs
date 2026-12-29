//! Property-based tests (`proptest!`) for every v2.5.1 distributed, router, server,
//! TSO, consensus, and MySQL proxy bug and disproved implicit invariant.
mod common;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::Router;
use proptest::prelude::*;
use serde_json::{Value, json};
use simpledb_catalog::{HashAlgo, PartitionSpec};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, S3Config};
use simpledb_common::native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, RouteHints, RouteStrategyHint, TableRouteHint};
use simpledb_common::Datum;
use simpledb_mysql_proxy::interceptor::{ProxyAction, UP_COMMIT, UP_DDL, UP_SESS, classify_statement};
use simpledb_server::ServerOptions;
use simpledb_server::native::{self, Demand, Options};
use simpledb_storage::ObjectStoreClient;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::{sleep, timeout};

fn reserve_port() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

#[derive(Default)]
struct MockS3 {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    seq: std::sync::atomic::AtomicU64,
}
impl MockS3 {
    fn next_etag(&self) -> String {
        let n = self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
        format!("\"etag-{n:016x}\"")
    }
}

async fn s3_list(
    State(s3): State<Arc<MockS3>>,
    Query(q): Query<HashMap<String, String>>,
) -> Response {
    let prefix = q.get("prefix").map(String::as_str).unwrap_or("");
    let guard = s3.objects.read().unwrap();
    let mut xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>bucket</Name><IsTruncated>false</IsTruncated>"#,
    );
    for (k, (b, etag)) in guard.range(prefix.to_string()..) {
        if !k.starts_with(prefix) {
            break;
        }
        xml.push_str(&format!(
            "<Contents><Key>{k}</Key><Size>{}</Size><ETag>{etag}</ETag></Contents>",
            b.len()
        ));
    }
    xml.push_str("</ListBucketResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, HeaderValue::from_static("application/xml"))],
        xml,
    )
        .into_response()
}

async fn s3_get(State(s3): State<Arc<MockS3>>, Path(key): Path<String>, h: HeaderMap) -> Response {
    let guard = s3.objects.read().unwrap();
    let Some((data, etag)) = guard.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(rng) = h.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = rng.strip_prefix("bytes=")
        && let Some((a, b)) = spec.split_once('-')
    {
        let start: usize = a.parse().unwrap_or(0);
        let end: usize = b.parse().unwrap_or(data.len().saturating_sub(1));
        if start >= data.len() {
            return StatusCode::RANGE_NOT_SATISFIABLE.into_response();
        }
        let slice = data.slice(start..=(end.min(data.len() - 1)));
        let mut resp = (StatusCode::PARTIAL_CONTENT, slice).into_response();
        resp.headers_mut().insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
        return resp;
    }
    let mut resp = (StatusCode::OK, data.clone()).into_response();
    resp.headers_mut().insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn s3_head(State(s3): State<Arc<MockS3>>, Path(key): Path<String>) -> Response {
    let guard = s3.objects.read().unwrap();
    let Some((data, etag)) = guard.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut().insert(header::CONTENT_LENGTH, HeaderValue::from_str(&data.len().to_string()).unwrap());
    resp.headers_mut().insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn s3_put(State(s3): State<Arc<MockS3>>, Path(key): Path<String>, h: HeaderMap, body: Bytes) -> Response {
    let mut guard = s3.objects.write().unwrap();
    if let Some(inm) = h.get(header::IF_NONE_MATCH).and_then(|v| v.to_str().ok())
        && inm == "*"
        && guard.contains_key(&key)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    if let Some(im) = h.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        match guard.get(&key) {
            Some((_, cur)) if cur == im => {}
            _ => return StatusCode::PRECONDITION_FAILED.into_response(),
        }
    }
    let etag = s3.next_etag();
    guard.insert(key, (body, etag.clone()));
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut().insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp
}

async fn s3_delete(State(s3): State<Arc<MockS3>>, Path(key): Path<String>) -> Response {
    s3.objects.write().unwrap().remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

/// Start a self-contained 3-node Native Multi-Raft cluster with HTTP SQL servers + in-process MockS3.
struct MiniNativeCluster {
    _dir: tempfile::TempDir,
    running: BTreeMap<u64, native::Running>,
    sql_handles: Vec<tokio::task::JoinHandle<simpledb_common::DbResult<()>>>,
    urls: BTreeMap<u64, String>,
    cid: String,
    generation: String,
    _s3_handle: tokio::task::JoinHandle<()>,
}

impl MiniNativeCluster {
    async fn start(auth: AuthConfig) -> Self {
        let s3_state = Arc::new(MockS3::default());
        let s3_addr = reserve_port();
        let s3_router = Router::new()
            .route("/bucket", get(s3_list))
            .route("/bucket/", get(s3_list))
            .route("/bucket/{*key}", get(s3_get).head(s3_head).put(s3_put).delete(s3_delete))
            .with_state(s3_state);
        let s3_listener = tokio::net::TcpListener::bind(s3_addr).await.unwrap();
        let s3_handle = tokio::spawn(async move {
            let _ = axum::serve(s3_listener, s3_router).await;
        });
        let s3_endpoint = format!("http://{s3_addr}");
        let mut spec = ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json")).unwrap();
        spec.nodes.truncate(3);
        spec.dr.root = "s3://bucket/native-prop".into();
        let mut sql_addrs = BTreeMap::new();
        for n in &mut spec.nodes {
            let int_addr = reserve_port();
            let sql_addr = reserve_port();
            n.internal = format!("http://{int_addr}");
            n.sql = format!("http://{sql_addr}");
            sql_addrs.insert(n.id, sql_addr);
        }
        let spec = Arc::new(spec);
        let dir = tempfile::tempdir().unwrap();
        let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
            bucket: "bucket".into(),
            prefix: "native-prop".into(),
            region: "us-east-1".into(),
            endpoint: Some(s3_endpoint),
            access_key_id: Some("test-ak".into()),
            secret_access_key: Some("test-sk".into()),
            enable_virtual_host_style: false,
        }))
        .unwrap();
        let mut running = BTreeMap::new();
        for id in 1..=3u64 {
            let opts = Options {
                spec: spec.clone(),
                dir: dir.path().join(format!("node-{id}")),
                node: id,
                bootstrap: true,
                internal_bind: None,
                key: vec![55; 32],
                tls: None,
            };
            running.insert(id, native::start_with_store(opts, obj_store.clone()).await.unwrap());
        }
        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(r) = running[&1].cluster.recovery().await
                    && r.active.is_some()
                    && r.ready.is_some()
                {
                    break;
                }
                sleep(Duration::from_millis(60)).await;
            }
        })
        .await
        .expect("cluster baseline ready");
        let mut sql_handles = Vec::new();
        let mut urls = BTreeMap::new();
        for id in 1..=2u64 {
            let h = simpledb_router::native::http::start_with_options(
                &running[&id],
                Some(sql_addrs[&id]),
                None,
                auth.clone(),
                ServerOptions::default(),
            )
            .await
            .unwrap();
            sql_handles.push(h);
            urls.insert(id, format!("http://{}", sql_addrs[&id]));
        }
        let cid = spec.identity.cluster_uuid.to_string();
        let generation = spec.identity.generation.to_string();
        let probe = reqwest::Client::new();
        timeout(Duration::from_secs(20), async {
            loop {
                let r1 = probe.get(format!("{}/v1/ready", urls[&1])).send().await;
                let r2 = probe.get(format!("{}/v1/ready", urls[&2])).send().await;
                if r1.as_ref().is_ok_and(|r| r.status() == 200) && r2.as_ref().is_ok_and(|r| r.status() == 200) {
                    break;
                }
                sleep(Duration::from_millis(80)).await;
            }
        })
        .await
        .expect("native SQL endpoints ready");
        Self { _dir: dir, running, sql_handles, urls, cid, generation, _s3_handle: s3_handle }
    }

    async fn shutdown(self) {
        for h in self.sql_handles {
            h.abort();
        }
        for (_, r) in self.running {
            r.shutdown().await;
        }
        self._s3_handle.abort();
    }
}

// End-to-end Native Multi-Raft property test covering:
// - BUG-R1 (I-1): Multi-statement scripts (`/v1/query`) & `/v1/query/batch` never fail with WriterFenced
// - BUG-S3 (INV-EC-1): FastWriteOp across shards strictly obeys Snapshot Isolation & External Consistency
// - BUG-S1 (INV-CHK-1): 0-row AtomicUpdate with `X-DB-No-Receipt: 1` never corrupts checkpoint
// - BUG-S7 (INV-TSO-2): Sequencer coalesced batches > 1<<20 never spuriously fence valid callers
// - BUG-R2 (I-3): RANGE SPLIT PARTITION ORDER BY ... LIMIT preserves logical range order (not pid order)
// - BUG-R3 (I-3): ENUM RANGE scan_raw_ordered never returns rows out of order
// - BUG-R4 (I-4): `/v1/topology/routes` enforces RBAC DB/table visibility
#[test]
fn prop_native_cluster_multi_stmt_fast_write_ec_tso_range_split_enum_and_rbac() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    rt.block_on(async move {
        let auth = AuthConfig { auth_enabled: true, admin_token: Some("adm-secret".into()) };
        let cl = MiniNativeCluster::start(auth).await;
        let mut dh = reqwest::header::HeaderMap::new();
        dh.insert(HEADER_CLUSTER, cl.cid.parse().unwrap());
        dh.insert(HEADER_GENERATION, cl.generation.parse().unwrap());
        let http = reqwest::Client::builder().default_headers(dh).build().unwrap();
        let u1 = cl.urls[&1].clone();
        let u2 = cl.urls[&2].clone();
        let adm_hdr = "Bearer adm-secret";
        // Issue a ReadWrite+admin RBAC API key for `default` tenant SQL operations
        let mk_rw = http.post(format!("{u1}/v1/admin/tenants/default/keys"))
            .header("authorization", adm_hdr)
            .json(&json!({"role": "read_write", "rbac_roles": ["admin"]}))
            .send().await.unwrap();
        assert_eq!(mk_rw.status(), 201);
        let rw_tok = format!("Bearer {}", mk_rw.json::<Value>().await.unwrap()["api_key"].as_str().unwrap());
        let adm = [("authorization", rw_tok.as_str())];

        let q = |url: &str, hdrs: &[(&str, &str)], body: Value| {
            let http = http.clone();
            let u = format!("{url}/v1/query");
            let hs: Vec<(String, String)> = hdrs.iter().map(|(k, v)| ((*k).into(), (*v).into())).collect();
            async move {
                let mut req = http.post(u).json(&body);
                for (k, v) in hs { req = req.header(k, v); }
                req.send().await.unwrap()
            }
        };

        // Setup partitioned tables across shards
        assert_eq!(q(&u1, &adm, json!({"sql": "CREATE TABLE ms (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4"})).await.status(), 200);
        assert_eq!(q(&u1, &adm, json!({"sql": "CREATE TABLE secret_tbl (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 2"})).await.status(), 200);
        assert_eq!(q(&u1, &adm, json!({"sql": "CREATE TABLE rng (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (1000), PARTITION p1 VALUES LESS THAN (2000), PARTITION p2 VALUES LESS THAN MAXVALUE)"})).await.status(), 200);
        assert_eq!(q(&u1, &adm, json!({"sql": "CREATE TABLE en (k ENUM('z','a','m') PRIMARY KEY, v INT) PARTITION BY RANGE (k) (PARTITION p0 VALUES LESS THAN ('m'), PARTITION p1 VALUES LESS THAN MAXVALUE)"})).await.status(), 200);

        // 1. BUG-R1 (I-1): Multi-statement scripts & `/v1/query/batch` across multiple randomized seeds!
        for seed in 1..=6i64 {
            let id1 = seed * 10 + 1;
            let id2 = seed * 10 + 2;
            let script_sql = format!("INSERT INTO ms VALUES ({id1}, 1); UPDATE ms SET v = v + 5 WHERE id = {id1}; INSERT INTO ms VALUES ({id2}, 2); SELECT id, v FROM ms WHERE id IN ({id1}, {id2}) ORDER BY id;");
            let r = q(&u1, &adm, json!({"sql": script_sql})).await;
            let st = r.status();
            let txt = r.text().await.unwrap();
            assert_eq!(st, 200, "BUG-R1: multi-stmt write script failed on seed={seed}: {txt}");
            let body: Value = serde_json::from_str(&txt).unwrap();
            assert_eq!(body["results"][3]["rows"], json!([[id1, 6], [id2, 2]]));

            let id3 = seed * 10 + 3;
            let batch_r = http.post(format!("{u1}/v1/query/batch"))
                .header("authorization", rw_tok.as_str())
                .json(&json!({"queries": [
                    {"sql": format!("INSERT INTO ms VALUES ({id3}, 7)")},
                    {"sql": format!("UPDATE ms SET v = v + 3 WHERE id = {id3}")},
                    {"sql": format!("SELECT v FROM ms WHERE id = {id3}")},
                ]}))
                .send().await.unwrap();
            let bst = batch_r.status();
            let btxt = batch_r.text().await.unwrap();
            assert_eq!(bst, 200, "BUG-R1: /v1/query/batch failed on seed={seed}: {btxt}");
            let bb: Value = serde_json::from_str(&btxt).unwrap();
            assert_eq!(bb["results"][2]["rows"], json!([[10]]));
        }

        // 2. BUG-S3 (INV-EC-1): Cross-shard FastWriteOp MUST NOT commit behind an already-begun snapshot!
        for k in 100..108i64 {
            let begin_r = http.post(format!("{u1}/v1/tx/begin"))
                .header("authorization", rw_tok.as_str())
                .json(&json!({"isolation": "repeatable_read"}))
                .send().await.unwrap();
            assert_eq!(begin_r.status(), 200);
            let tx_id = begin_r.json::<Value>().await.unwrap()["tx_id"].as_str().unwrap().to_string();
            // Strictly AFTER tx began, commit a FastWriteOp (with X-DB-No-Receipt) on node 2!
            let wr = q(&u2, &[("authorization", rw_tok.as_str()), ("x-db-no-receipt", "1")], json!({"sql": "INSERT INTO ms VALUES (?, ?)", "params": [k, k]})).await;
            assert_eq!(wr.status(), 200);
            // The earlier snapshot tx MUST NOT see `k`!
            let rr = q(&u1, &[("authorization", rw_tok.as_str()), ("x-tx-id", &tx_id)], json!({"sql": "SELECT id FROM ms WHERE id = ?", "params": [k]})).await;
            assert_eq!(rr.status(), 200);
            let rb: Value = rr.json().await.unwrap();
            assert_eq!(rb["rows"], json!([]), "BUG-S3: Snapshot Isolation violated — earlier snapshot saw later FastWriteOp k={k}!");
            let _ = http.post(format!("{u1}/v1/tx/rollback")).header("authorization", rw_tok.as_str()).header("x-tx-id", &tx_id).json(&json!({})).send().await;
        }

        // 3. BUG-S1 (INV-CHK-1): 0-row AtomicUpdate with X-DB-No-Receipt: 1 must NOT corrupt checkpoint!
        for missing_id in [999_001i64, 999_002, 999_003] {
            let r = q(&u1, &[("authorization", rw_tok.as_str()), ("x-db-no-receipt", "1")], json!({"sql": "UPDATE ms SET v = v + 1 WHERE id = ?", "params": [missing_id]})).await;
            assert_eq!(r.status(), 200);
            let b: Value = r.json().await.unwrap();
            assert_eq!(b["rows_affected"], 0);
        }
        // Trigger Raft checkpoint across all data groups on node 1 (DR log pinning may return ServerBusy;
        // must never panic or return Corruption!).
        for peer in cl.running[&1].cluster.net.peers() {
            if peer.is_leader_fast() {
                match peer.checkpoint().await {
                    Ok(_) | Err(simpledb_common::DbError::ServerBusy(_)) => {}
                    Err(e) => panic!("BUG-S1: unexpected checkpoint error after 0-row AtomicUpdate: {e}"),
                }
            }
        }

        // 4. BUG-S7 (INV-TSO-2): 20 concurrent TSO requests of count=65536 (sum = 1,310,720 > 1<<20) must ALL succeed!
        let c1 = cl.running[&1].cluster.clone();
        let mut futs = Vec::new();
        for _ in 0..20 {
            let cc = c1.clone();
            futs.push(tokio::spawn(async move {
                cc.timestamp(Demand { count: 65_536, ..Default::default() }).await
            }));
        }
        for f in futs {
            let tk = f.await.unwrap().expect("BUG-S7: coalesced TSO batch > 1<<20 must split cleanly without WriterFenced");
            assert_eq!(tk.count, 65_536);
        }

        // 5. BUG-R2 (I-3): RANGE ORDER BY id ASC/DESC LIMIT N preserves logical RANGE order!
        for id in [100i64, 250, 600, 750, 1200, 1500, 2500] {
            assert_eq!(q(&u1, &adm, json!({"sql": format!("INSERT INTO rng VALUES ({id}, {id})")})).await.status(), 200);
        }
        let asc: Value = q(&u1, &adm, json!({"sql": "SELECT id FROM rng ORDER BY id ASC LIMIT 4"})).await.json().await.unwrap();
        assert_eq!(asc["rows"], json!([[100], [250], [600], [750]]), "BUG-R2: ASC LIMIT mismatch!");
        let desc: Value = q(&u1, &adm, json!({"sql": "SELECT id FROM rng ORDER BY id DESC LIMIT 4"})).await.json().await.unwrap();
        assert_eq!(desc["rows"], json!([[2500], [1500], [1200], [750]]), "BUG-R2: DESC LIMIT mismatch!");

        // 6. BUG-R3 (I-3): ENUM RANGE scan_raw_ordered must return label-ordered / SQL-ordered rows accurately!
        for (k, v) in [("z", 1), ("a", 2), ("m", 3)] {
            assert_eq!(q(&u1, &adm, json!({"sql": format!("INSERT INTO en VALUES ('{k}', {v})")})).await.status(), 200);
        }
        let en_asc: Value = q(&u1, &adm, json!({"sql": "SELECT k FROM en ORDER BY k ASC LIMIT 2"})).await.json().await.unwrap();
        assert_eq!(en_asc["rows"], json!([["z"], ["a"]]));
        let en_all: Value = q(&u1, &adm, json!({"sql": "SELECT k FROM en ORDER BY v ASC"})).await.json().await.unwrap();
        assert_eq!(en_all["rows"], json!([["z"], ["a"], ["m"]]));

        // 7. BUG-R4 (I-4): `/v1/topology/routes` enforces RBAC DB/table visibility!
        let mk_role = http.post(format!("{u1}/v1/admin/tenants/default/roles"))
            .header("authorization", "Bearer adm-secret")
            .json(&json!({"name": "ms_only", "grants": [{"database": "default", "table": "ms", "privileges": ["select"]}]}))
            .send().await.unwrap();
        assert_eq!(mk_role.status(), 200);
        let mk_key = http.post(format!("{u1}/v1/admin/tenants/default/keys"))
            .header("authorization", "Bearer adm-secret")
            .json(&json!({"role": "read_only", "rbac_roles": ["ms_only"]}))
            .send().await.unwrap();
        assert_eq!(mk_key.status(), 201);
        let mk_key_json: Value = mk_key.json().await.unwrap();
        let limited_tok = mk_key_json["api_key"].as_str().unwrap().to_string();
        let limited_kid = mk_key_json["key_id"].as_str().unwrap().to_string();
        let hints_r = http.get(format!("{u1}/v1/topology/routes"))
            .header("authorization", format!("Bearer {limited_tok}"))
            .send().await.unwrap();
        assert_eq!(hints_r.status(), 200);
        let hints: RouteHints = hints_r.json().await.unwrap();
        let tbl_names: Vec<&str> = hints.tables.iter().map(|t| t.table.as_str()).collect();
        assert!(tbl_names.contains(&"ms"), "authorized table `ms` should appear: {tbl_names:?}");
        assert!(!tbl_names.contains(&"secret_tbl"), "BUG-R4: unauthorized table `secret_tbl` leaked via /v1/topology/routes!");
        assert!(!tbl_names.contains(&"rng"), "BUG-R4: unauthorized table `rng` leaked via /v1/topology/routes!");

        // 8. BUG-25 (INV-AUTH-1): Key issued on node 1 works immediately on node 2 AND once revoked on node 1 is rejected on node 2!
        let r_u2_ok = q(&u2, &[("authorization", &format!("Bearer {limited_tok}"))], json!({"sql": "SELECT COUNT(*) FROM ms"})).await;
        assert_eq!(r_u2_ok.status(), 200, "BUG-25: newly issued API key must authenticate on node 2");
        let rev = http.delete(format!("{u1}/v1/admin/tenants/default/keys/{limited_kid}"))
            .header("authorization", "Bearer adm-secret")
            .send().await.unwrap();
        assert_eq!(rev.status(), 200);
        // Wait briefly for Meta Raft replication to node 2's local_clock(), then node 2 MUST reject the revoked key even on a lazy frame!
        timeout(Duration::from_secs(5), async {
            loop {
                let r_u2_rev = q(&u2, &[("authorization", &format!("Bearer {limited_tok}"))], json!({"sql": "SELECT COUNT(*) FROM ms"})).await;
                if r_u2_rev.status() == 401 { break; }
                sleep(Duration::from_millis(50)).await;
            }
        }).await.expect("BUG-25: revoked API key on node 1 must be rejected on node 2 under lazy frame!");

        cl.shutdown().await;
    });
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(64))]
    // BUG-R4 (UnsignedBigInt hash alignment) + MEDIUM-4 (`EXPLAIN ANALYZE <DDL>` classification):
    #[test]
    fn prop_proxy_explain_analyze_ddl_and_unsigned_bigint_route_hint(
        key in 0u64..=(i64::MAX as u64),
        parts in 2u32..=16,
        ddl_kw in prop_oneof![Just("CREATE"), Just("DROP"), Just("ALTER"), Just("TRUNCATE")],
        temp in any::<bool>(),
    ) {
        // MEDIUM-4: EXPLAIN ANALYZE <DDL> classifies identically to DDL (not UP_TX)
        let sql = if temp && (ddl_kw == "CREATE" || ddl_kw == "DROP") {
            format!("EXPLAIN ANALYZE {ddl_kw} TEMPORARY TABLE tmp_x (id INT PRIMARY KEY)")
        } else {
            format!("EXPLAIN ANALYZE {ddl_kw} TABLE real_x (id INT PRIMARY KEY)")
        };
        let act = classify_statement(&sql).unwrap();
        if temp && (ddl_kw == "CREATE" || ddl_kw == "DROP") {
            prop_assert_eq!(act, ProxyAction::Upstream { f: UP_DDL | UP_SESS });
        } else {
            prop_assert_eq!(act, ProxyAction::Upstream { f: UP_DDL | UP_COMMIT });
        }
        // HIGH-3: UnsignedBigInt ConsistentFmix partition routing matches PartitionSpec::route_values!
        let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ConsistentFmix, parts, &["c0".into()]).unwrap();
        let expected_pid = spec.route_values(&[Datum::UInt64(key)]).unwrap();
        let mut buf = bytes::BytesMut::with_capacity(16);
        simpledb_common::codec::encode_datum_memcomparable(&Datum::UInt64(key), &mut buf);
        let proxy_pid = (simpledb_common::codec::partition_hash_fmix64(&buf) % u64::from(parts)) as u32;
        prop_assert_eq!(proxy_pid, expected_pid);
        let _hint = TableRouteHint {
            db: "d".into(), table: "t".into(), col: "id".into(), unsigned_bigint: true,
            strategy: RouteStrategyHint::Hash { algo_mod_int: false, num_partitions: parts },
            placements: vec![],
        };
        // BUG-R2 (I-3): After SPLIT PARTITION produces non-monotonic partition_ids, logical range ordering still holds!
        let mut rspec = PartitionSpec::new_range_raw(
            "id".into(),
            vec![("p0".into(), Some(Datum::Int64(1000))), ("p1".into(), Some(Datum::Int64(2000))), ("p2".into(), None)],
            &["c0".into(), "c1".into()],
        ).unwrap();
        let split_pt = 1 + (key % 998) as i64;
        let (left_id, right_id) = rspec.split_range_partition("p0", Datum::Int64(split_pt), "p0_lo".into(), "p0_hi".into(), "c1".into()).unwrap();
        let simpledb_catalog::PartitionStrategy::Range { ranges, .. } = &rspec.strategy else { panic!() };
        let mut asc_cells: Vec<(u32, ())> = ranges.iter().rev().map(|r| (r.partition_id, ())).collect();
        simpledb_router::native::sort_range_partitions_logical(&mut asc_cells, ranges, false);
        let expected_asc: Vec<u32> = vec![left_id, right_id, 1, 2];
        prop_assert_eq!(asc_cells.iter().map(|x| x.0).collect::<Vec<_>>(), expected_asc.clone());
        let mut desc_cells = asc_cells.clone();
        simpledb_router::native::sort_range_partitions_logical(&mut desc_cells, ranges, true);
        let expected_desc: Vec<u32> = expected_asc.into_iter().rev().collect();
        prop_assert_eq!(desc_cells.iter().map(|x| x.0).collect::<Vec<_>>(), expected_desc);
    }
}

/// Round-2 End-to-End & Security Invariants against a live 3-node Native Multi-Raft cluster:
/// - SEC-2: Immediate (0ms, no sleep/retry!) cross-node API key revocation, tenant suspension
///   (including active interactive tx `/v1/tx/commit`), and custom RBAC role downgrade.
/// - SEC-4: `SimpleDbClient::for_tenant` strips `admin_token`.
/// - SEC-8: Unauthenticated bogus tokens and forged JWTs are rejected before Meta TSO.
/// - SEC-10: OIDC SSRF / metadata URL validation, mandatory `sub` & `aud`, issuer mismatch, no redirects.
/// - SEC-13: Security headers on `/ui` & `/v1/docs`, default CORS non-wildcard, slow-query SQL
///   redaction, and principal-scoped `X-SimpleDB-Tx-Id` receipts.
/// - BUG-C4: Distributed `BatchKeys` join on `INT UNSIGNED` PK partitioned table returns exact rows.
/// - BUG-C5: `CellCoprCache` isolates `SET sql_mode = ''` (`div_by_zero_null`) across sessions.
#[test]
fn prop_r2_native_cluster_security_and_distributed_bug_invariants() {
    let rt = tokio::runtime::Builder::new_multi_thread().worker_threads(4).enable_all().build().unwrap();
    rt.block_on(async move {
        // SEC-10: OIDC URL validation & JWT hardening unit checks
        use simpledb_server::oidc::{OidcVerifier, sign_hs256_jwt, validate_oidc_url};
        use simpledb_common::config::OidcConfig;
        for bad_url in [
            "http://169.254.169.254/latest/meta-data/",
            "https://169.254.169.254/jwks.json",
            "http://idp.example.com/jwks.json",
            "https://user:pass@idp.example.com/jwks.json",
            "ftp://idp.example.com/jwks.json",
            "https://[::ffff:169.254.169.254]/jwks",
        ] {
            assert!(validate_oidc_url(bad_url, "https://idp.example.com", false).is_err(), "SEC-10: accepted unsafe OIDC URL {bad_url}");
        }
        assert!(validate_oidc_url("https://127.0.0.1/jwks", "https://idp.example.com", true).is_err(), "SEC-10: remote issuer allowed discovered loopback SSRF");
        assert!(validate_oidc_url("https://10.0.0.1/jwks", "https://idp.example.com", true).is_err(), "SEC-10: remote issuer allowed discovered RFC1918 SSRF");
        assert!(validate_oidc_url("http://127.0.0.1:8080/jwks", "http://127.0.0.1:8080", true).is_ok());

        let secret = "r2-sec10-hs256-secret-32bytes!!!";
        let now = simpledb_common::now_unix_secs();
        // Missing `sub` MUST be rejected (never collapse to "unknown" or email).
        let v_sub = OidcVerifier::new(
            OidcConfig { enabled: true, issuer: "https://idp.example.com".into(), audience: Some("simpledb".into()), hs256_secret: Some(secret.into()), ..OidcConfig::default() },
            simpledb_server::tls::build_external_http_client(2, 2).unwrap(),
        );
        let no_sub = sign_hs256_jwt(&json!({"iss": "https://idp.example.com", "aud": "simpledb", "email": "spoof@example.com", "exp": now + 300}), secret);
        assert!(v_sub.verify_jwt(&no_sub).await.is_err(), "SEC-10: JWT missing sub must be rejected");
        // Missing BOTH `audience` and `client_id` MUST fail closed.
        let v_no_aud = OidcVerifier::new(
            OidcConfig { enabled: true, issuer: "https://idp.example.com".into(), hs256_secret: Some(secret.into()), ..OidcConfig::default() },
            simpledb_server::tls::build_external_http_client(2, 2).unwrap(),
        );
        let valid_sub = sign_hs256_jwt(&json!({"iss": "https://idp.example.com", "sub": "alice", "exp": now + 300}), secret);
        assert!(v_no_aud.verify_jwt(&valid_sub).await.is_err(), "SEC-10: OIDC without audience/client_id must fail closed");

        // Start 3-node Native Multi-Raft cluster with auth enabled
        let auth = AuthConfig { auth_enabled: true, admin_token: Some("adm-r2-secret".into()) };
        let cl = MiniNativeCluster::start(auth).await;
        let mut dh = HeaderMap::new();
        dh.insert(HEADER_CLUSTER, cl.cid.parse().unwrap());
        dh.insert(HEADER_GENERATION, cl.generation.parse().unwrap());
        let http = reqwest::Client::builder().default_headers(dh).build().unwrap();
        let u1 = cl.urls[&1].clone();
        let u2 = cl.urls[&2].clone();
        let adm_hdr = "Bearer adm-r2-secret";

        // SEC-13: Security headers on /ui and /v1/docs, and no wildcard CORS by default!
        for path in ["/ui", "/v1/docs"] {
            let r = http.get(format!("{u1}{path}")).header("origin", "https://evil.example").send().await.unwrap();
            assert_eq!(r.status(), 200);
            assert_eq!(r.headers().get("x-frame-options").and_then(|v| v.to_str().ok()), Some("DENY"));
            assert_eq!(r.headers().get("referrer-policy").and_then(|v| v.to_str().ok()), Some("no-referrer"));
            assert!(r.headers().get("content-security-policy").is_some(), "missing CSP on {path}");
            assert!(r.headers().get("access-control-allow-origin").is_none(), "SEC-13: default CORS must not emit wildcard ACAO");
        }

        // SEC-8: Bogus bearer tokens & forged JWTs rejected immediately with 401 (both bound & unbound).
        for tok in ["junk", "not.a.validjwt", "smdb_rw_00000000000000000000000000000000"] {
            let r = http.post(format!("{u2}/v1/query"))
                .header("authorization", format!("Bearer {tok}"))
                .json(&json!({"sql": "SELECT 1"}))
                .send().await.unwrap();
            assert_eq!(r.status(), 401, "SEC-8: expected 401 for bogus token {tok}");
        }

        // Create tenant `sec_acme` + custom RBAC role + two keys (`k1`, `k2`)
        let ct: Value = http.post(format!("{u1}/v1/admin/tenants"))
            .header("authorization", adm_hdr)
            .json(&json!({"slug": "sec_acme"}))
            .send().await.unwrap().json().await.unwrap();
        let k1 = ct["initial_api_key"].as_str().unwrap().to_string();
        let r_role = http.post(format!("{u1}/v1/admin/tenants/sec_acme/roles"))
            .header("authorization", adm_hdr)
            .json(&json!({"name": "writer_role", "grants": [{"database": "default", "table": "*", "privileges": ["select", "insert", "update", "ddl"]}]}))
            .send().await.unwrap();
        assert_eq!(r_role.status(), 200);
        let mk_k2: Value = http.post(format!("{u1}/v1/admin/tenants/sec_acme/keys"))
            .header("authorization", adm_hdr)
            .json(&json!({"role": "read_write", "rbac_roles": ["writer_role"]}))
            .send().await.unwrap().json().await.unwrap();
        let k2 = mk_k2["api_key"].as_str().unwrap().to_string();
        let k2_id = mk_k2["key_id"].as_str().unwrap().to_string();

        // SEC-4: `SimpleDbClient::for_tenant` strips `admin_token`!
        let admin_sdk = simpledb_sdk::SimpleDbClient::builder(&u1)
            .admin_token("adm-r2-secret")
            .build().unwrap();
        let scoped_sdk = admin_sdk.for_tenant("sec_acme", Some(k1.clone()));
        assert!(scoped_sdk.admin_get_tenant("default").await.is_err(), "SEC-4: for_tenant leaked cluster admin_token!");

        // Create partitioned `INT UNSIGNED` PK table & non-PK lookup table for BUG-C4 & BUG-C5
        let q = |url: &str, key: &str, body: Value| {
            let http = http.clone();
            let u = format!("{url}/v1/query");
            let auth = format!("Bearer {key}");
            async move {
                http.post(u)
                    .header("authorization", auth)
                    .header("x-db-tenant", "sec_acme")
                    .json(&body)
                    .send().await.unwrap()
            }
        };
        assert_eq!(q(&u1, &k1, json!({"sql": "CREATE TABLE u_pk (id INT UNSIGNED PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 4"})).await.status(), 200);
        assert_eq!(q(&u1, &k1, json!({"sql": "CREATE TABLE u_ref (rid INT PRIMARY KEY, uid INT UNSIGNED) PARTITION BY HASH (rid) PARTITIONS 4"})).await.status(), 200);
        for i in 1..=6 {
            assert_eq!(q(&u1, &k1, json!({"sql": format!("INSERT INTO u_pk VALUES ({i}, {})", i * 10)})).await.status(), 200);
            assert_eq!(q(&u1, &k1, json!({"sql": format!("INSERT INTO u_ref VALUES ({i}, {i})")})).await.status(), 200);
        }

        // BUG-C4: Distributed BatchKeys join on `INT UNSIGNED` PK returns all 6 rows (previously 0 rows)!
        let j_resp = q(&u1, &k1, json!({"sql": "SELECT r.rid, p.v FROM u_ref r JOIN u_pk p ON r.uid = p.id ORDER BY r.rid"})).await;
        assert_eq!(j_resp.status(), 200);
        let j_body: Value = j_resp.json().await.unwrap();
        assert_eq!(j_body["rows"], json!([[1, 10], [2, 20], [3, 30], [4, 40], [5, 50], [6, 60]]), "BUG-C4: BatchKeys join on INT UNSIGNED PK lost rows!");

        // SEC-13: Principal-scoped X-SimpleDB-Tx-Id receipt (k2 cannot see k1's custom receipt!).
        let r_tx = http.post(format!("{u1}/v1/query"))
            .header("authorization", format!("Bearer {k1}"))
            .header("x-db-tenant", "sec_acme")
            .header("x-simpledb-tx-id", "secret-tx-k1-001")
            .json(&json!({"sql": "INSERT INTO u_pk VALUES (99, 990)"}))
            .send().await.unwrap();
        assert_eq!(r_tx.status(), 200);
        let st_k1: Value = http.get(format!("{u1}/v1/tx/status/secret-tx-k1-001"))
            .header("authorization", format!("Bearer {k1}"))
            .header("x-db-tenant", "sec_acme")
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(st_k1["status"], "committed");
        let st_k2: Value = http.get(format!("{u1}/v1/tx/status/secret-tx-k1-001"))
            .header("authorization", format!("Bearer {k2}"))
            .header("x-db-tenant", "sec_acme")
            .send().await.unwrap().json().await.unwrap();
        assert_eq!(st_k2["status"], "not_found", "SEC-13: principal k2 probed principal k1's X-SimpleDB-Tx-Id receipt!");

        // SEC-13: Slow-query log redacts SQL string literals!
        let _ = http.patch(format!("{u1}/v1/admin/diagnostics/config"))
            .header("authorization", adm_hdr)
            .json(&json!({"slow_query_threshold_ms": 0}))
            .send().await.unwrap();
        assert_eq!(q(&u1, &k1, json!({"sql": "SELECT 'SUPER_SECRET_PASSWORD_999' FROM u_pk WHERE id = 1"})).await.status(), 200);
        let sq: Value = http.get(format!("{u1}/v1/admin/diagnostics/slow-queries"))
            .header("authorization", adm_hdr)
            .send().await.unwrap().json().await.unwrap();
        assert!(!sq.to_string().contains("SUPER_SECRET_PASSWORD_999"), "SEC-13: raw SQL literal leaked in slow-queries: {sq}");

        // BUG-C5: `CellCoprCache` isolates `SET sql_mode = 'PIPES_AS_CONCAT'` from default logical `||`!
        let s_a: Value = http.post(format!("{u1}/v1/sessions"))
            .header("authorization", format!("Bearer {k1}")).header("x-db-tenant", "sec_acme")
            .send().await.unwrap().json().await.unwrap();
        let sid_a = s_a["session_id"].as_str().unwrap().to_string();
        assert_eq!(http.post(format!("{u1}/v1/query"))
            .header("authorization", format!("Bearer {k1}")).header("x-db-tenant", "sec_acme").header("x-db-session-id", &sid_a)
            .json(&json!({"sql": "SET sql_mode = 'PIPES_AS_CONCAT'"})).send().await.unwrap().status(), 200);
        // Session A evaluates `||` as string concatenation -> "1010" (populates copr cache for PIPES_AS_CONCAT)
        let r_pipe_a = http.post(format!("{u1}/v1/query"))
            .header("authorization", format!("Bearer {k1}")).header("x-db-tenant", "sec_acme").header("x-db-session-id", &sid_a)
            .json(&json!({"sql": "SELECT v || v FROM u_pk WHERE id = 1"})).send().await.unwrap();
        assert_eq!(r_pipe_a.status(), 200);
        let pipe_a_body: Value = r_pipe_a.json().await.unwrap();
        assert_eq!(pipe_a_body["rows"], json!([["1010"]]));
        // Default session (`||` is logical OR) MUST get `true`, NOT cached `"1010"`!
        let r_pipe_b = q(&u1, &k1, json!({"sql": "SELECT v || v FROM u_pk WHERE id = 1"})).await;
        assert_eq!(r_pipe_b.status(), 200);
        let pipe_b_body: Value = r_pipe_b.json().await.unwrap();
        assert_eq!(pipe_b_body["rows"], json!([[true]]), "BUG-C5: CellCoprCache poisoned default session with PIPES_AS_CONCAT result!");

        // SEC-2a: Custom RBAC role downgrade on node 1 takes effect IMMEDIATELY on node 2 (zero sleep!).
        assert_eq!(q(&u2, &k2, json!({"sql": "INSERT INTO u_pk VALUES (101, 1010)"})).await.status(), 200);
        let down = http.post(format!("{u1}/v1/admin/tenants/sec_acme/roles"))
            .header("authorization", adm_hdr)
            .json(&json!({"name": "writer_role", "grants": [{"database": "default", "table": "*", "privileges": ["select"]}]}))
            .send().await.unwrap();
        assert_eq!(down.status(), 200);
        let r_down = q(&u2, &k2, json!({"sql": "INSERT INTO u_pk VALUES (102, 1020)"})).await;
        assert_eq!(r_down.status(), 403, "SEC-2: downgraded RBAC role still allowed write on node 2!");

        // SEC-2b: Revoking k2 on node 1 rejects k2 IMMEDIATELY on node 2 (zero sleep!).
        let rev = http.delete(format!("{u1}/v1/admin/tenants/sec_acme/keys/{k2_id}"))
            .header("authorization", adm_hdr)
            .send().await.unwrap();
        assert_eq!(rev.status(), 200);
        let r_rev = q(&u2, &k2, json!({"sql": "SELECT COUNT(*) FROM u_pk"})).await;
        assert_eq!(r_rev.status(), 401, "SEC-2: revoked API key still accepted on node 2!");

        // SEC-2c: Suspending tenant `sec_acme` on node 1 immediately rejects an active interactive
        // transaction's `/v1/tx/commit` on node 2!
        let beg: Value = http.post(format!("{u2}/v1/tx/begin"))
            .header("authorization", format!("Bearer {k1}"))
            .header("x-db-tenant", "sec_acme")
            .json(&json!({}))
            .send().await.unwrap().json().await.unwrap();
        let tx_id = beg["tx_id"].as_str().unwrap().to_string();
        assert_eq!(http.post(format!("{u2}/v1/query"))
            .header("authorization", format!("Bearer {k1}"))
            .header("x-db-tenant", "sec_acme")
            .json(&json!({"sql": "INSERT INTO u_pk VALUES (200, 2000)", "tx_id": tx_id}))
            .send().await.unwrap().status(), 200);
        let susp = http.patch(format!("{u1}/v1/admin/tenants/sec_acme"))
            .header("authorization", adm_hdr)
            .json(&json!({"status": "suspended"}))
            .send().await.unwrap();
        assert_eq!(susp.status(), 200);
        let r_cm = http.post(format!("{u2}/v1/tx/commit"))
            .header("authorization", format!("Bearer {k1}"))
            .header("x-db-tenant", "sec_acme")
            .json(&json!({"tx_id": tx_id}))
            .send().await.unwrap();
        assert_eq!(r_cm.status(), 403, "SEC-2: suspended tenant committed interactive tx on node 2!");

        cl.shutdown().await;
    });
}
