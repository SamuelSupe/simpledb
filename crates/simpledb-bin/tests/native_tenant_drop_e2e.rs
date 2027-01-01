use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use simpledb_catalog::native::{MetaQuery, MetaReply, admission};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, S3Config};
use simpledb_common::native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, META, Mode};
use simpledb_server::ServerOptions;
use simpledb_server::native::{
    self, Collect, Options, Running, collect_native, replay_archive_with_store,
};
use simpledb_storage::{ObjectStoreClient, StorageEngine};
use simpledb_storage::engine::native::transaction::audit_archive;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::time::{sleep, timeout};
use uuid::Uuid;

fn reserve_port() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

/// Minimal in-process S3 mock supporting conditional PUT (`If-None-Match`/`If-Match`),
/// `ETag`, `GET` (full + byte range), `HEAD`, `DELETE`, and `ListObjectsV2`.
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
        r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>test</Name><IsTruncated>false</IsTruncated>"#,
    );
    for (k, (data, etag)) in guard.iter() {
        if k.starts_with(prefix) {
            xml.push_str(&format!(
                "<Contents><Key>{k}</Key><ETag>{etag}</ETag><Size>{}</Size><LastModified>2026-01-01T00:00:00.000Z</LastModified></Contents>",
                data.len()
            ));
        }
    }
    xml.push_str("</ListBucketResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        xml,
    )
        .into_response()
}

async fn s3_get(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
) -> Response {
    let entry = s3.objects.read().unwrap().get(&key).cloned();
    let Some((data, etag)) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok())
        && im.trim() != etag.as_str()
        && format!("\"{}\"", im.trim().trim_matches('"')) != etag
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    let (status, body) = if let Some(rng) = headers.get(header::RANGE).and_then(|v| v.to_str().ok())
        && let Some(spec) = rng.strip_prefix("bytes=")
        && let Some((a, b)) = spec.split_once('-')
    {
        let start: usize = a.parse().unwrap_or(0);
        let end_incl: usize = b.parse().unwrap_or(data.len().saturating_sub(1));
        let end = (end_incl + 1).min(data.len());
        (StatusCode::PARTIAL_CONTENT, data.slice(start.min(end)..end))
    } else {
        (StatusCode::OK, data)
    };
    let mut resp = (status, body.clone()).into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&body.len().to_string()).unwrap(),
    );
    resp
}

async fn s3_head(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
) -> Response {
    let entry = s3.objects.read().unwrap().get(&key).cloned();
    let Some((data, etag)) = entry else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&data.len().to_string()).unwrap(),
    );
    resp
}

async fn s3_put(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let mut guard = s3.objects.write().unwrap();
    if let Some(inm) = headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        && inm.trim() == "*"
        && guard.contains_key(&key)
    {
        return StatusCode::PRECONDITION_FAILED.into_response();
    }
    if let Some(im) = headers.get(header::IF_MATCH).and_then(|v| v.to_str().ok()) {
        let cur = guard.get(&key).map(|(_, e)| e.as_str());
        let expected = format!("\"{}\"", im.trim().trim_matches('"'));
        if cur != Some(expected.as_str()) {
            return StatusCode::PRECONDITION_FAILED.into_response();
        }
    }
    let etag = s3.next_etag();
    guard.insert(key, (body, etag.clone()));
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp
}

async fn s3_delete(
    State(s3): State<Arc<MockS3>>,
    Path((_bucket, key)): Path<(String, String)>,
) -> Response {
    s3.objects.write().unwrap().remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

async fn start_mock_s3() -> (String, tokio::task::JoinHandle<()>) {
    let s3 = Arc::new(MockS3::default());
    let app = Router::new()
        .route("/{bucket}", get(s3_list))
        .route("/{bucket}/", get(s3_list))
        .route(
            "/{bucket}/{*key}",
            get(s3_get).head(s3_head).put(s3_put).delete(s3_delete),
        )
        .with_state(s3);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let h = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), h)
}

struct ThreeNodeCluster {
    data_root: PathBuf,
    _tempdir: tempfile::TempDir,
    spec: Arc<ClusterSpec>,
    obj_store: ObjectStoreClient,
    auth: AuthConfig,
    running: BTreeMap<u64, Running>,
    sql_handles: Vec<tokio::task::JoinHandle<simpledb_common::DbResult<()>>>,
    sql_addrs: BTreeMap<u64, SocketAddr>,
    sql_urls: BTreeMap<u64, String>,
    s3_task: tokio::task::JoinHandle<()>,
    client: reqwest::Client,
}

impl ThreeNodeCluster {
    async fn start(mode: Mode, auth: AuthConfig, dr_interval_ms: u64) -> Self {
        let (s3_endpoint, s3_task) = start_mock_s3().await;
        let mut spec =
            ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json"))
                .unwrap();
        spec.dr.mode = mode;
        spec.dr.interval_ms = dr_interval_ms;
        spec.nodes.truncate(3);

        let mut sql_addrs = BTreeMap::new();
        let mut sql_urls = BTreeMap::new();
        for node in &mut spec.nodes {
            let internal_addr = reserve_port();
            let sql_addr = reserve_port();
            node.internal = format!("http://{internal_addr}");
            node.sql = format!("http://{sql_addr}");
            sql_addrs.insert(node.id, sql_addr);
            sql_urls.insert(node.id, node.sql.clone());
        }
        spec.streams.clear();
        spec.streams.insert("ls-0".into(), vec![1, 2, 3]);
        spec.streams.insert("ls-1".into(), vec![1, 2, 3]);
        spec.streams.insert("ls-2".into(), vec![1, 2, 3]);
        spec.default_cell = "ls-0".into();

        let spec = Arc::new(spec);
        let tempdir = tempfile::tempdir().unwrap();
        let data_root = tempdir.path().to_path_buf();
        let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
            bucket: "simpledb-tenant-drop-test".into(),
            prefix: format!("cluster-{}", Uuid::new_v4().simple()),
            region: "us-east-1".into(),
            endpoint: Some(s3_endpoint),
            access_key_id: Some("test-ak".into()),
            secret_access_key: Some("test-sk".into()),
            enable_virtual_host_style: false,
        }))
        .unwrap();

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(15))
            .build()
            .unwrap();

        let mut cluster = Self {
            data_root,
            _tempdir: tempdir,
            spec,
            obj_store,
            auth,
            running: BTreeMap::new(),
            sql_handles: Vec::new(),
            sql_addrs,
            sql_urls,
            s3_task,
            client,
        };
        cluster.boot_all(true).await;
        cluster
    }

    async fn boot_all(&mut self, bootstrap: bool) {
        for id in 1..=3u64 {
            let opts = Options {
                spec: self.spec.clone(),
                dir: self.data_root.join(format!("node-{id}")),
                node: id,
                bootstrap,
                internal_bind: None,
                key: vec![88; 32],
                tls: None,
            };
            self.running.insert(
                id,
                native::start_with_store(opts, self.obj_store.clone())
                    .await
                    .unwrap(),
            );
        }

        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(r) = self.running[&1].cluster.recovery().await
                    && r.active.is_some()
                    && r.ready.is_some()
                {
                    break;
                }
                sleep(Duration::from_millis(80)).await;
            }
        })
        .await
        .expect("native cluster DR baseline should publish");

        for id in 1..=3u64 {
            let h = simpledb_router::native::http::start_with_options(
                &self.running[&id],
                Some(self.sql_addrs[&id]),
                None,
                self.auth.clone(),
                ServerOptions::default(),
            )
            .await
            .unwrap();
            self.sql_handles.push(h);
        }

        timeout(Duration::from_secs(25), async {
            loop {
                let mut ready = 0;
                for id in 1..=3u64 {
                    if self
                        .client
                        .get(format!("{}/v1/ready", self.sql_urls[&id]))
                        .send()
                        .await
                        .is_ok_and(|r| r.status() == 200)
                    {
                        ready += 1;
                    }
                }
                if ready == 3 {
                    break;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("all 3 native SQL nodes should become ready");
    }

    async fn stop_nodes(&mut self) {
        for (_, r) in std::mem::take(&mut self.running) {
            r.shutdown().await;
        }
        for h in self.sql_handles.drain(..) {
            let _ = timeout(Duration::from_secs(4), h).await;
        }
    }

    async fn restart_cluster(&mut self) {
        self.stop_nodes().await;
        self.boot_all(false).await;
    }

    async fn shutdown(mut self) {
        self.stop_nodes().await;
        self.s3_task.abort();
    }

    fn meta_leader_and_followers(&self) -> (u64, Vec<u64>) {
        let leader = (1..=3u64)
            .find(|id| {
                self.running[id]
                    .cluster
                    .net
                    .peer(META)
                    .is_some_and(|p| p.is_serving_leader())
            })
            .expect("one Meta voter must be serving leader");
        let followers = (1..=3u64).filter(|&id| id != leader).collect();
        (leader, followers)
    }

    fn req(&self, method: reqwest::Method, node: u64, path: &str) -> reqwest::RequestBuilder {
        let id = self.spec.identity;
        self.client
            .request(method, format!("{}{path}", self.sql_urls[&node]))
            .header(HEADER_CLUSTER, id.cluster_uuid.to_string())
            .header(HEADER_GENERATION, id.generation.to_string())
    }

    async fn query(
        &self,
        node: u64,
        tenant: &str,
        bearer: &str,
        sql: &str,
    ) -> (StatusCode, Value) {
        let resp = self
            .req(reqwest::Method::POST, node, "/v1/query")
            .header("x-db-tenant", tenant)
            .bearer_auth(bearer)
            .json(&json!({"sql": sql}))
            .send()
            .await
            .unwrap();
        let st = resp.status();
        let body: Value = resp.json().await.unwrap_or(Value::Null);
        (st, body)
    }

    async fn total_live_sst_bytes(&self) -> u64 {
        let (leader, _) = self.meta_leader_and_followers();
        let info = self.running[&leader].cluster.info();
        info.lsm.values().map(|s| s.live_bytes).sum()
    }

    async fn any_sst_references_tenant(&self, tid: u64) -> bool {
        for gid in [2u64, 3, 4] {
            for id in 1..=3u64 {
                if let Ok(m) = self.running[&id].cluster.local_machine(gid) {
                    let mf = m.manifest();
                    if mf
                        .l0_ssts
                        .iter()
                        .chain(mf.levels.iter().flatten())
                        .any(|s| s.tenant_bytes.contains_key(&tid))
                    {
                        return true;
                    }
                }
            }
        }
        false
    }

    async fn count_raw_tenant_keys_across_shards(&self, tid: u64) -> u64 {
        let (leader, _) = self.meta_leader_and_followers();
        let mut total = 0u64;
        for gid in [2u64, 3, 4] {
            if let Ok(m) = self.running[&leader].cluster.local_machine(gid) {
                let v = m.view();
                let start = simpledb_common::codec::tenant_key_prefix(tid);
                let end = simpledb_common::codec::tenant_key_end(tid);
                let rows = v.scan_raw(&start, &end, v.limit()).await.unwrap();
                total += rows.len() as u64;
            }
        }
        total
    }

    async fn meta_has_tenant_catalog_or_slug(&self, tid: u64, slug: &str) -> bool {
        let (leader, _) = self.meta_leader_and_followers();
        let c = &self.running[&leader].cluster;
        let MetaReply::Admission(ans) = c
            .read_meta(MetaQuery::Admission(admission::Query::Catalog {
                cursor: None,
                tables: Default::default(),
            }))
            .await
            .unwrap()
        else {
            panic!("expected Admission catalog reply");
        };
        let admission::Reply::Catalog(feed) = *ans else {
            panic!("expected Catalog feed");
        };
        let slug_key = simpledb_common::codec::encode_tenant_slug_key(slug);
        for d in feed.updates {
            for raw in d.values.0.into_values().flatten() {
                if raw.len() < 8 {
                    continue;
                }
                let klen = u64::from_le_bytes(raw[..8].try_into().unwrap()) as usize;
                if raw.len() < 8 + klen {
                    continue;
                }
                let key = &raw[8..8 + klen];
                if key == slug_key.as_ref()
                    || simpledb_common::codec::extract_tenant_id(key) == Some(tid)
                {
                    return true;
                }
            }
        }
        false
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn native_3node_tenant_drop_fencing_purge_reclamation_and_restart() {
    let admin_tok = "native-drop-admin-secret";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let mut c = ThreeNodeCluster::start(Mode::Balanced, auth, 1_500).await;
    let (leader, followers) = c.meta_leader_and_followers();
    let f1 = followers[0];
    let f2 = followers[1];

    // 1. Built-in `default` tenant MUST NEVER be deletable (403 Forbidden).
    let def_del = c
        .req(reqwest::Method::DELETE, leader, "/v1/admin/tenants/default")
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(
        def_del.status(),
        StatusCode::FORBIDDEN,
        "deleting built-in default tenant must return 403 Forbidden"
    );

    // Issue an API key for `default`, create a table + row to verify default remains 100% intact.
    let def_key_resp: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants/default/keys")
        .bearer_auth(admin_tok)
        .json(&json!({"role": "read_write"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let def_key = def_key_resp["api_key"].as_str().unwrap().to_owned();
    assert_eq!(
        c.query(
            leader,
            "default",
            &def_key,
            "CREATE TABLE def_t (id BIGINT PRIMARY KEY, name VARCHAR(64))"
        )
        .await
        .0,
        200
    );
    assert_eq!(
        c.query(leader, "default", &def_key, "INSERT INTO def_t VALUES (1, 'root-ok')")
            .await
            .0,
        200
    );

    // 2. Create `tenant_a` and `tenant_b` (+ secondary API key & custom RBAC role for `tenant_a`).
    let ca: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "tenant_a"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tid_a = ca["tenant"]["tenant_id"].as_u64().unwrap();
    let key_a1 = ca["initial_api_key"].as_str().unwrap().to_owned();

    let role_resp = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants/tenant_a/roles")
        .bearer_auth(admin_tok)
        .json(&json!({
            "name": "editor",
            "grants": [{"database": "*", "table": "*", "privileges": ["select", "insert", "update"]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(role_resp.status(), 200);

    let key_a2_resp: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants/tenant_a/keys")
        .bearer_auth(admin_tok)
        .json(&json!({"role": "read_write", "rbac_roles": ["editor"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key_a2 = key_a2_resp["api_key"].as_str().unwrap().to_owned();

    let cb: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "tenant_b"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tid_b = cb["tenant"]["tenant_id"].as_u64().unwrap();
    let key_b = cb["initial_api_key"].as_str().unwrap().to_owned();
    assert!(tid_a > 1 && tid_b > tid_a);

    // 3. Create 6-partition HASH tables (spanning all 3 shards!) with local UNIQUE BTree AND
    //    local JSON INVERTED indexes on BOTH `tenant_a` and `tenant_b`.
    let create_ddl = "CREATE TABLE items ( \
        id BIGINT NOT NULL, \
        email VARCHAR(128) NOT NULL, \
        payload VARCHAR(2048) NOT NULL, \
        doc JSON, \
        PRIMARY KEY (id), \
        UNIQUE KEY uk_id_email (id, email), \
        KEY idx_doc_inv (doc) USING INVERTED \
    ) PARTITION BY HASH (id) PARTITIONS 6";
    assert_eq!(c.query(leader, "tenant_a", &key_a1, create_ddl).await.0, 200);
    assert_eq!(c.query(leader, "tenant_b", &key_b, create_ddl).await.0, 200);

    // Populate `tenant_a` with multi-KB incompressible rows across all 3 shards (so Zstd-compressed
    // SST reclamation is large and unambiguous) and `tenant_b` with distinct rows across all 3 shards.
    let incompressible = |seed: u64, len: usize| -> String {
        const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
        let mut x = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(1);
        let mut out = String::with_capacity(len);
        for _ in 0..len {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            out.push(ALPHABET[(x as usize) % ALPHABET.len()] as char);
        }
        out
    };
    for id in 1..=24i64 {
        let pad = incompressible(id as u64, 1800);
        let sql_a = format!(
            "INSERT INTO items (id, email, payload, doc) VALUES ({id}, 'a{id}@acme.test', '{pad}', '{{\"city\":\"Tokyo\",\"rank\":{id}}}')"
        );
        let (st, body) = c.query(leader, "tenant_a", &key_a1, &sql_a).await;
        assert_eq!(st, 200, "tenant_a insert {id} failed: {body}");
    }
    for id in 1..=9i64 {
        let sql_b = format!(
            "INSERT INTO items (id, email, payload, doc) VALUES ({id}, 'b{id}@beta.test', 'keep-{id}', '{{\"city\":\"Osaka\",\"rank\":{id}}}')"
        );
        let (st, body) = c.query(leader, "tenant_b", &key_b, &sql_b).await;
        assert_eq!(st, 200, "tenant_b insert {id} failed: {body}");
    }

    // Flush MemTables to L0 SSTs across all 3 shards so `tenant_a`'s rows/indexes live in real SSTs!
    c.running[&leader].cluster.flush_all_groups().await.unwrap();
    let sst_bytes_before_drop = c.total_live_sst_bytes().await;
    assert!(
        sst_bytes_before_drop > 16_384,
        "flushed SST bytes must reflect tenant_a incompressible data before drop, got {sst_bytes_before_drop}"
    );
    assert!(
        c.any_sst_references_tenant(tid_a).await,
        "flushed SSTs must contain tenant_a before drop"
    );

    // Also insert additional rows into active MemTable for `tenant_a` so BOTH MemTable & SSTs hold data.
    for id in 25..=30i64 {
        let pad = incompressible(id as u64, 1800);
        let sql_a = format!(
            "INSERT INTO items (id, email, payload, doc) VALUES ({id}, 'a{id}@acme.test', '{pad}', '{{\"city\":\"Berlin\",\"rank\":{id}}}')"
        );
        assert_eq!(c.query(leader, "tenant_a", &key_a1, &sql_a).await.0, 200);
    }

    // Warm up lazy frames, Meta leases, TenantRegistry caches, and CellCoprCache on ALL 3 nodes!
    for node in [leader, f1, f2] {
        let (st, body) = c
            .query(node, "tenant_a", &key_a1, "SELECT COUNT(*) FROM items")
            .await;
        assert_eq!(st, 200, "warm query on node {node} failed: {body}");
        assert_eq!(body["rows"][0][0], 30);

        let (st2, _) = c
            .query(node, "tenant_a", &key_a2, "SELECT id FROM items WHERE id = 1")
            .await;
        assert_eq!(st2, 200);

        let (stb, bodyb) = c
            .query(node, "tenant_b", &key_b, "SELECT COUNT(*) FROM items")
            .await;
        assert_eq!(stb, 200);
        assert_eq!(bodyb["rows"][0][0], 9);
    }

    // Open an interactive transaction WITH a distributed row lock (`FOR UPDATE`) on follower `f1`
    // for `tenant_a` right before deletion!
    let tx_begin: Value = c
        .req(reqwest::Method::POST, f1, "/v1/tx/begin")
        .header("x-db-tenant", "tenant_a")
        .bearer_auth(&key_a1)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = tx_begin["tx_id"].as_str().unwrap().to_owned();
    let lock_resp = c
        .req(reqwest::Method::POST, f1, "/v1/query")
        .header("x-db-tenant", "tenant_a")
        .header("x-tx-id", &tx_id)
        .bearer_auth(&key_a1)
        .json(&json!({"sql": "SELECT id FROM items WHERE id = 1 FOR UPDATE"}))
        .send()
        .await
        .unwrap();
    assert_eq!(lock_resp.status(), 200);

    // 4. Execute `DELETE /v1/admin/tenants/tenant_a` on Meta follower `f2` (proving forwarding/routing works from any node!).
    let del_resp = c
        .req(reqwest::Method::DELETE, f2, "/v1/admin/tenants/tenant_a")
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(del_resp.status(), 200);
    let del_body: Value = del_resp.json().await.unwrap();
    assert_eq!(del_body["deleted"], true);
    assert_eq!(del_body["tenant_id"], tid_a);

    // 5. IMMEDIATE cross-node fencing across ALL 3 nodes (with Auth + `allow_lazy` active!):
    for node in [leader, f1, f2] {
        for key in [&key_a1, &key_a2] {
            let (st, body) = c
                .query(node, "tenant_a", key, "SELECT id FROM items WHERE id = 1")
                .await;
            assert!(
                matches!(
                    st,
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
                ),
                "deleted tenant_a must be IMMEDIATELY blocked on node {node}, got {st}: {body}"
            );
        }
    }

    // In-flight interactive transaction on follower `f1` MUST fail to commit!
    let commit_after = c
        .req(reqwest::Method::POST, f1, "/v1/tx/commit")
        .header("x-db-tenant", "tenant_a")
        .header("x-tx-id", &tx_id)
        .bearer_auth(&key_a1)
        .json(&json!({}))
        .send()
        .await
        .unwrap();
    assert_ne!(
        commit_after.status(),
        StatusCode::OK,
        "in-flight tx for deleted tenant_a must be fenced/aborted"
    );

    // Admin GET & LIST reflect deletion immediately, and all distributed row locks for tenant_a are gone.
    assert_eq!(
        c.req(reqwest::Method::GET, leader, "/v1/admin/tenants/tenant_a")
            .bearer_auth(admin_tok)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NOT_FOUND
    );
    for id in 1..=3u64 {
        for gid in [2u64, 3, 4] {
            assert_eq!(
                c.running[&id].cluster.lock_service().held_entry_count(gid),
                0,
                "node {id} group {gid} must hold 0 locks after tenant_a drop"
            );
        }
    }

    // Verify 0 raw keys for `tid_a` across ALL 3 shards AND 0 Meta catalog / slug / API key entries!
    assert_eq!(
        c.count_raw_tenant_keys_across_shards(tid_a).await,
        0,
        "all Data shards must return 0 live keys for dropped tenant_a"
    );
    assert!(
        !c.meta_has_tenant_catalog_or_slug(tid_a, "tenant_a").await,
        "Meta catalog must contain ZERO entries, GlobalTableMeta, API keys, or RBAC roles for tenant_a"
    );

    // Verify `tenant_b` (including UNIQUE + JSON INVERTED index queries) and `default` are 100% intact!
    for node in [leader, f1, f2] {
        let (stb, bodyb) = c
            .query(
                node,
                "tenant_b",
                &key_b,
                "SELECT COUNT(*) FROM items WHERE JSON_EXTRACT(doc, '$.city') = 'Osaka'",
            )
            .await;
        assert_eq!(stb, 200, "tenant_b inverted index query failed on node {node}: {bodyb}");
        assert_eq!(bodyb["rows"][0][0], 9);

        let (std, bodyd) = c
            .query(node, "default", &def_key, "SELECT name FROM def_t WHERE id = 1")
            .await;
        assert_eq!(std, 200);
        assert_eq!(bodyd["rows"][0][0], "root-ok");
    }

    // 6. Physical SST space reclamation after flush + GC floor advance + automatic compaction!
    c.running[&leader].cluster.flush_all_groups().await.unwrap();
    let max_drop_ts: u64 = [2u64, 3, 4]
        .into_iter()
        .filter_map(|gid| {
            c.running[&leader]
                .cluster
                .local_machine(gid)
                .ok()
                .and_then(|m| m.manifest().dropped_tenants.get(&tid_a).copied())
        })
        .max()
        .expect("dropped_tenants must record tid_a before compaction");

    // Advance every node's reader floor and DR backup `safe_ts` strictly past `max_drop_ts`.
    assert_eq!(
        c.query(
            leader,
            "default",
            &def_key,
            "INSERT INTO def_t VALUES (2, 'advance-clock')"
        )
        .await
        .0,
        200
    );
    for node in [leader, f1, f2] {
        assert_eq!(
            c.query(node, "default", &def_key, "SELECT COUNT(*) FROM def_t")
                .await
                .0,
            200
        );
    }
    c.running[&leader].cluster.publish_round(true).await.unwrap();

    // Verify the public `collect_native` RPC probe succeeds, then execute the real 2-phase
    // Meta/Data `Change::Collect` (`Operation::Garbage`) barrier using Meta's committed TSO
    // clock horizon (`clock_state().next`) so the test does not depend on wall-clock drift from
    // 30s TSO reservation windows while still strictly enforcing `oldest_reader`, `backup_safe_ts`,
    // and the 10s retention window in `Admission::collection`.
    let _probe = collect_native(
        &c.running[&leader].cluster.net,
        Collect {
            job: Uuid::new_v4(),
            through: 1,
            retain_secs: 10,
            apply: false,
        },
    )
    .await
    .unwrap();
    let limits = timeout(Duration::from_secs(15), async {
        loop {
            let clk = c.running[&leader].cluster.clock_state().await.unwrap();
            let admission::Reply::Collection(lim) = c.running[&leader]
                .cluster
                .admission_query(admission::Query::Collection {
                    wall_ts: clk.next,
                    retain_ms: 10_000,
                })
                .await
                .unwrap()
            else {
                panic!("expected Admission::Collection reply");
            };
            if lim.max_through > max_drop_ts {
                break lim;
            }
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("reader floors and backup safe_ts must advance strictly past max_drop_ts");
    let gc_job = Uuid::new_v4();
    c.running[&leader]
        .cluster
        .begin_change(
            gc_job,
            admission::Change::Collect {
                through: limits.max_through,
                now: limits.now,
                retain_ms: 10_000,
            },
        )
        .await
        .unwrap();
    let gc_done = c.running[&leader]
        .cluster
        .finish_change(gc_job, true)
        .await
        .unwrap();
    assert!(
        gc_done.final_at.is_some(),
        "GC barrier must complete across all shards"
    );

    // Wait for `serve_streams` background compaction across all 3 shards to physically reclaim SSTs!
    timeout(Duration::from_secs(20), async {
        loop {
            if !c.any_sst_references_tenant(tid_a).await {
                break;
            }
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("compaction must physically remove all SST references to dropped tenant_a");

    let sst_bytes_after_reclaim = c.total_live_sst_bytes().await;
    assert!(
        sst_bytes_after_reclaim < sst_bytes_before_drop,
        "physical SST bytes must shrink after tenant_a drop + compaction ({sst_bytes_after_reclaim} < {sst_bytes_before_drop})"
    );

    // 7. Full 3-node cluster restart: `tenant_a` MUST NOT resurrect, while `tenant_b` & `default` remain 100% intact!
    c.restart_cluster().await;
    let (leader2, followers2) = c.meta_leader_and_followers();
    for node in [leader2, followers2[0], followers2[1]] {
        let (st, _) = c
            .query(node, "tenant_a", &key_a1, "SELECT COUNT(*) FROM items")
            .await;
        assert!(
            matches!(
                st,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
            ),
            "restarted node {node} must NOT resurrect tenant_a, got {st}"
        );
        let (stb, bodyb) = c
            .query(node, "tenant_b", &key_b, "SELECT COUNT(*) FROM items")
            .await;
        assert_eq!(stb, 200);
        assert_eq!(bodyb["rows"][0][0], 9);

        let (std, bodyd) = c
            .query(node, "default", &def_key, "SELECT name FROM def_t WHERE id = 1")
            .await;
        assert_eq!(std, 200);
        assert_eq!(bodyd["rows"][0][0], "root-ok");
    }
    assert_eq!(c.count_raw_tenant_keys_across_shards(tid_a).await, 0);
    assert!(!c.meta_has_tenant_catalog_or_slug(tid_a, "tenant_a").await);

    // Recreating slug `tenant_a` after deletion allocates a brand-new `tenant_id` with empty data!
    let reborn: Value = c
        .req(reqwest::Method::POST, leader2, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "tenant_a"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let new_tid_a = reborn["tenant"]["tenant_id"].as_u64().unwrap();
    let new_key_a = reborn["initial_api_key"].as_str().unwrap().to_owned();
    assert!(new_tid_a > tid_b, "reborn tenant must get a strictly newer tenant_id");
    let (st_old_tbl, _) = c
        .query(leader2, "tenant_a", &new_key_a, "SELECT COUNT(*) FROM items")
        .await;
    assert_ne!(st_old_tbl, 200, "reborn tenant_a must NOT see old dropped tables");

    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn native_3node_strict_mode_tenant_drop_and_dr_replay() {
    let admin_tok = "native-strict-drop-admin";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let c = ThreeNodeCluster::start(Mode::Strict, auth, 1_500).await;
    let (leader, followers) = c.meta_leader_and_followers();

    // Create `strict_drop` and `strict_keep`.
    let cd: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "strict_drop"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tid_drop = cd["tenant"]["tenant_id"].as_u64().unwrap();
    let key_drop = cd["initial_api_key"].as_str().unwrap().to_owned();

    let ck: Value = c
        .req(reqwest::Method::POST, leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "strict_keep"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tid_keep = ck["tenant"]["tenant_id"].as_u64().unwrap();
    let key_keep = ck["initial_api_key"].as_str().unwrap().to_owned();

    let ddl = "CREATE TABLE ledger (id BIGINT PRIMARY KEY, val VARCHAR(64)) PARTITION BY HASH (id) PARTITIONS 6";
    assert_eq!(c.query(leader, "strict_drop", &key_drop, ddl).await.0, 200);
    assert_eq!(c.query(leader, "strict_keep", &key_keep, ddl).await.0, 200);

    for id in 1..=9i64 {
        assert_eq!(
            c.query(
                leader,
                "strict_drop",
                &key_drop,
                &format!("INSERT INTO ledger VALUES ({id}, 'drop-{id}')")
            )
            .await
            .0,
            200
        );
        assert_eq!(
            c.query(
                leader,
                "strict_keep",
                &key_keep,
                &format!("INSERT INTO ledger VALUES ({id}, 'keep-{id}')")
            )
            .await
            .0,
            200
        );
    }

    // Delete `strict_drop` in `Mode::Strict` (must wait for S3 Strict archive proof across all shards!).
    let del = c
        .req(reqwest::Method::DELETE, followers[0], "/v1/admin/tenants/strict_drop")
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(del.status(), 200);

    // Verify immediate fencing + survival of `strict_keep`.
    for node in [leader, followers[0], followers[1]] {
        let (st_d, _) = c
            .query(node, "strict_drop", &key_drop, "SELECT COUNT(*) FROM ledger")
            .await;
        assert!(matches!(
            st_d,
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
        ));
        let (st_k, body_k) = c
            .query(node, "strict_keep", &key_keep, "SELECT COUNT(*) FROM ledger")
            .await;
        assert_eq!(st_k, 200);
        assert_eq!(body_k["rows"][0][0], 9);
    }

    // Capture spec + object store, shut down live nodes cleanly, and run offline S3 DR replay!
    let spec = c.spec.clone();
    let obj_store = c.obj_store.clone();
    // Publish a clean final DR cut before shutdown so Meta's slug deletion is archived too
    // and all shards advance to `round + 1` with `strict_delta == false`.
    c.running[&leader].cluster.publish_round(true).await.unwrap();
    // Verify idempotent crash-recovery retry of `drop_tenant_all_groups` in `round + 1`
    // completes promptly without hanging in `wait_strict_protected`!
    timeout(
        Duration::from_secs(5),
        c.running[&leader].cluster.drop_tenant_all_groups(tid_drop),
    )
    .await
    .expect("idempotent Mode::Strict drop_tenant_all_groups retry in round+1 must not hang")
    .unwrap();
    // Wait until all nodes see shutdown cleanly (keeping mock S3 alive for offline DR replay!).
    let ThreeNodeCluster {
        mut running,
        mut sql_handles,
        s3_task,
        ..
    } = c;
    for (_, r) in std::mem::take(&mut running) {
        r.shutdown().await;
    }
    for h in sql_handles.drain(..) {
        let _ = timeout(Duration::from_secs(4), h).await;
    }

    let rebuilt = replay_archive_with_store(spec, obj_store).await.unwrap();
    audit_archive(&rebuilt.groups, rebuilt.manifest.strict.as_ref()).unwrap();

    // Verify ZERO keys for `tid_drop` and ALL rows for `tid_keep` in the offline S3 DR replay!
    let mut keep_keys = 0usize;
    for (&gid, m) in &rebuilt.groups {
        let v = m.view();
        let drop_rows = v
            .scan_raw(
                &simpledb_common::codec::tenant_key_prefix(tid_drop),
                &simpledb_common::codec::tenant_key_end(tid_drop),
                v.limit(),
            )
            .await
            .unwrap();
        assert!(
            drop_rows.is_empty(),
            "DR replay shard {gid} must NOT resurrect dropped tenant {tid_drop}, found {} keys",
            drop_rows.len()
        );
        let k_rows = v
            .scan_raw(
                &simpledb_common::codec::tenant_key_prefix(tid_keep),
                &simpledb_common::codec::tenant_key_end(tid_keep),
                v.limit(),
            )
            .await
            .unwrap();
        keep_keys += k_rows.len();
    }
    assert!(
        keep_keys >= 9,
        "DR replay must retain all 9 rows of surviving tenant_keep, got {keep_keys}"
    );

    // Verify replayed Meta catalog has ZERO entries for `tid_drop` / `strict_drop`!
    let MetaReply::Admission(ans) = rebuilt
        .meta
        .query(&MetaQuery::Admission(admission::Query::Catalog {
            cursor: None,
            tables: Default::default(),
        }))
        .unwrap()
    else {
        panic!("expected Admission catalog reply");
    };
    let admission::Reply::Catalog(feed) = *ans else {
        panic!("expected Catalog feed");
    };
    let drop_slug_key = simpledb_common::codec::encode_tenant_slug_key("strict_drop");
    for d in feed.updates {
        for raw in d.values.0.into_values().flatten() {
            if raw.len() < 8 {
                continue;
            }
            let klen = u64::from_le_bytes(raw[..8].try_into().unwrap()) as usize;
            if raw.len() < 8 + klen {
                continue;
            }
            let key = &raw[8..8 + klen];
            assert_ne!(
                key,
                drop_slug_key.as_ref(),
                "DR replayed Meta must NOT contain deleted tenant slug"
            );
            assert_ne!(
                simpledb_common::codec::extract_tenant_id(key),
                Some(tid_drop),
                "DR replayed Meta must NOT contain deleted tenant catalog slots"
            );
        }
    }

    s3_task.abort();
}
