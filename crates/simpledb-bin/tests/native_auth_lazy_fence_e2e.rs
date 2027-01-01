use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, OidcConfig, S3Config};
use simpledb_common::native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, META, Node};
use simpledb_common::now_unix_secs;
use simpledb_server::ServerOptions;
use simpledb_server::native::{self, Options, Running};
use simpledb_server::oidc::sign_hs256_jwt;
use simpledb_storage::ObjectStoreClient;
use std::collections::{BTreeMap, HashMap};
use std::net::{SocketAddr, TcpListener};
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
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

struct FourNodeCluster {
    _data_root: tempfile::TempDir,
    spec: Arc<ClusterSpec>,
    running: BTreeMap<u64, Running>,
    sql_handles: Vec<tokio::task::JoinHandle<simpledb_common::DbResult<()>>>,
    sql_urls: BTreeMap<u64, String>,
    s3_task: tokio::task::JoinHandle<()>,
    client: reqwest::Client,
}

impl FourNodeCluster {
    async fn start(auth: AuthConfig, oidc: Option<OidcConfig>, dr_interval_ms: u64) -> Self {
        let (s3_endpoint, s3_task) = start_mock_s3().await;
        let mut spec =
            ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json"))
                .unwrap();
        spec.dr.interval_ms = dr_interval_ms;
        spec.nodes.truncate(3);

        // Add Node 4 as a Non-Meta Data Node (`meta: false, data: true`).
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
        let n4_internal = reserve_port();
        let n4_sql = reserve_port();
        spec.nodes.push(Node {
            id: 4,
            store_id: Uuid::new_v4(),
            host: "db-4".into(),
            zone: Some("zone-4".into()),
            sql: format!("http://{n4_sql}"),
            internal: format!("http://{n4_internal}"),
            peer_cert_sha256: None,
            meta: false,
            data: true,
        });
        sql_addrs.insert(4, n4_sql);
        sql_urls.insert(4, format!("http://{n4_sql}"));
        // Place Data streams across all 4 nodes while keeping Meta on [1, 2, 3].
        spec.streams.insert("ls-0".into(), vec![1, 2, 3]);
        spec.streams.insert("ls-1".into(), vec![2, 3, 4]);
        spec.streams.insert("ls-2".into(), vec![3, 4, 1]);

        let spec = Arc::new(spec);
        let data_root = tempfile::tempdir().unwrap();
        let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
            bucket: "simpledb-auth-lazy-test".into(),
            prefix: format!("cluster-{}", Uuid::new_v4().simple()),
            region: "us-east-1".into(),
            endpoint: Some(s3_endpoint),
            access_key_id: Some("test-ak".into()),
            secret_access_key: Some("test-sk".into()),
            enable_virtual_host_style: false,
        }))
        .unwrap();

        let mut running = BTreeMap::new();
        for id in 1..=4u64 {
            let opts = Options {
                spec: spec.clone(),
                dir: data_root.path().join(format!("node-{id}")),
                node: id,
                bootstrap: true,
                internal_bind: None,
                key: vec![77; 32],
                tls: None,
            };
            running.insert(
                id,
                native::start_with_store(opts, obj_store.clone())
                    .await
                    .unwrap(),
            );
        }

        // Wait for initial DR baseline publication so SQL admission opens.
        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(r) = running[&1].cluster.recovery().await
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

        // Start SQL HTTP listeners on ALL 4 nodes (3 Meta+Data + 1 Non-Meta Data).
        let mut sql_handles = Vec::new();
        for id in 1..=4u64 {
            let opts = ServerOptions {
                oidc: oidc.clone(),
                ..ServerOptions::default()
            };
            let h = simpledb_router::native::http::start_with_options(
                &running[&id],
                Some(sql_addrs[&id]),
                None,
                auth.clone(),
                opts,
            )
            .await
            .unwrap();
            sql_handles.push(h);
        }

        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();

        // Wait for all 4 SQL endpoints to report ready.
        timeout(Duration::from_secs(25), async {
            loop {
                let mut ready = 0;
                for id in 1..=4u64 {
                    if client
                        .get(format!("{}/v1/ready", sql_urls[&id]))
                        .send()
                        .await
                        .is_ok_and(|r| r.status() == 200)
                    {
                        ready += 1;
                    }
                }
                if ready == 4 {
                    break;
                }
                sleep(Duration::from_millis(100)).await;
            }
        })
        .await
        .expect("all 4 native SQL nodes should become ready");

        // Sanity check: Node 4 is genuinely a Non-Meta Data Node!
        assert!(
            running[&4].cluster.net.peer(META).is_none(),
            "node 4 must NOT host Meta Raft"
        );
        assert!(
            running[&4].cluster.local_clock().is_err(),
            "node 4 local_clock() must be Err (non-Meta data node)"
        );

        Self {
            _data_root: data_root,
            spec,
            running,
            sql_handles,
            sql_urls,
            s3_task,
            client,
        }
    }

    fn meta_leader_and_follower(&self) -> (u64, u64) {
        let leader = (1..=3u64)
            .find(|id| {
                self.running[id]
                    .cluster
                    .net
                    .peer(META)
                    .is_some_and(|p| p.is_serving_leader())
            })
            .expect("one Meta voter must be serving leader");
        let follower = (1..=3u64).find(|id| *id != leader).unwrap();
        (leader, follower)
    }

    fn total_meta_tso_requests(&self) -> u64 {
        (1..=3u64)
            .map(|id| self.running[&id].cluster.clock_stats().requests)
            .sum()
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

    async fn shutdown(mut self) {
        for (_, r) in std::mem::take(&mut self.running) {
            r.shutdown().await;
        }
        for h in self.sql_handles.drain(..) {
            let _ = timeout(Duration::from_secs(3), h).await;
        }
        self.s3_task.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn native_multiraft_auth_oidc_non_meta_lazy_zero_tso_and_immediate_security_fencing() {
    let admin_tok = "native-adm-secret";
    let hs_secret = "native-lazy-fence-hs256-secret-32b";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let oidc = OidcConfig {
        enabled: true,
        issuer: "https://idp.native.test".into(),
        audience: Some("simpledb".into()),
        hs256_secret: Some(hs_secret.into()),
        default_role: "readonly".into(),
        admin_role: Some("platform_admin".into()),
        ..OidcConfig::default()
    };

    // Use a 10s DR archive cut interval so periodic DR cuts do not race the 0-TSO measurement burst.
    let c = FourNodeCluster::start(auth, Some(oidc), 10_000).await;
    let (meta_leader, meta_follower) = c.meta_leader_and_follower();
    let non_meta: u64 = 4;

    // 1. Create non-default tenant `acme` on Meta Leader.
    let create_resp = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "acme"}))
        .send()
        .await
        .unwrap();
    assert_eq!(create_resp.status(), 201);
    let created: Value = create_resp.json().await.unwrap();
    let acme_key = created["initial_api_key"].as_str().unwrap().to_owned();

    // Fetch `acme` key_id so we can revoke `acme_key` later.
    let get_t: Value = c
        .req(reqwest::Method::GET, meta_leader, "/v1/admin/tenants/acme")
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acme_key_id = get_t["api_keys"][0]["key_id"].as_str().unwrap().to_owned();

    // Issue a control RW key (`acme_keep_key`) and create custom RBAC role `editor` (SELECT + INSERT).
    let keep_resp: Value = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants/acme/keys")
        .bearer_auth(admin_tok)
        .json(&json!({"role": "read_write"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acme_keep_key = keep_resp["api_key"].as_str().unwrap().to_owned();

    let role_resp = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants/acme/roles")
        .bearer_auth(admin_tok)
        .json(&json!({
            "name": "editor",
            "grants": [{"database": "*", "table": "*", "privileges": ["select", "insert"]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(role_resp.status(), 200);

    let editor_key_resp: Value = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants/acme/keys")
        .bearer_auth(admin_tok)
        .json(&json!({"role": "read_write", "rbac_roles": ["editor"]}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let acme_editor_key = editor_key_resp["api_key"].as_str().unwrap().to_owned();

    let now = now_unix_secs();
    let oidc_editor_jwt = sign_hs256_jwt(
        &json!({
            "iss": "https://idp.native.test",
            "aud": "simpledb",
            "sub": "alice@acme.test",
            "tenant": "acme",
            "exp": now + 600,
            "roles": ["editor"]
        }),
        hs_secret,
    );

    // 2. Seed table + row under non-default tenant `acme`.
    let (st, _) = c
        .query(
            meta_leader,
            "acme",
            &acme_key,
            "CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64))",
        )
        .await;
    assert_eq!(st, 200);
    let (st, _) = c
        .query(
            meta_leader,
            "acme",
            &acme_key,
            "INSERT INTO kv (id, val) VALUES (1, 'v1')",
        )
        .await;
    assert_eq!(st, 200);

    // 3. Warm up catalog, SQL template cache, TenantRegistry cache, and Meta leases on all 3 roles.
    for node in [meta_leader, meta_follower, non_meta] {
        for _ in 0..3 {
            let (st, body) = c
                .query(node, "acme", &acme_key, "SELECT val FROM kv WHERE id = 1")
                .await;
            assert_eq!(st, 200, "warmup API-key query failed on node {node}: {body}");
            assert_eq!(body["rows"], json!([["v1"]]));

            let (st2, body2) = c
                .query(
                    node,
                    "acme",
                    &oidc_editor_jwt,
                    "SELECT val FROM kv WHERE id = 1",
                )
                .await;
            assert_eq!(st2, 200, "warmup OIDC query failed on node {node}: {body2}");
            assert_eq!(body2["rows"], json!([["v1"]]));
        }
    }

    // Verify Non-Meta Data Node #4 holds a live, non-invalidated bounded Meta lease!
    let n4_lease = c.running[&non_meta].cluster.meta_lease_state();
    assert!(!n4_lease.invalidated);
    assert!(n4_lease.leased_until.is_some());
    assert!(n4_lease.security_epoch >= 2);

    // 4. PROVE 0 Meta TSO RTTs in steady state across ALL 3 node roles (including Non-Meta Node #4)
    //    with Auth enabled, OIDC enabled, and non-default tenant `acme`!
    let tso_before = c.total_meta_tso_requests();
    for _ in 0..10 {
        for node in [non_meta, meta_follower, meta_leader] {
            let (st, body) = c
                .query(node, "acme", &acme_key, "SELECT val FROM kv WHERE id = 1")
                .await;
            assert_eq!(st, 200, "lazy API-key query failed on node {node}: {body}");
            assert_eq!(body["rows"], json!([["v1"]]));
        }
        let (st_oidc, body_oidc) = c
            .query(
                non_meta,
                "acme",
                &oidc_editor_jwt,
                "SELECT val FROM kv WHERE id = 1",
            )
            .await;
        assert_eq!(st_oidc, 200, "lazy OIDC query failed on non-meta node: {body_oidc}");
        assert_eq!(body_oidc["rows"], json!([["v1"]]));
    }
    let tso_after = c.total_meta_tso_requests();
    assert_eq!(
        tso_after, tso_before,
        "steady-state Auth+OIDC+non-default-tenant queries on Meta Leader/Follower/Non-Meta Node must consume 0 Meta TSO RTTs (before={tso_before}, after={tso_after})"
    );

    // 5. IMMEDIATE API KEY REVOCATION (issued via Meta Follower -> 2-phase push invalidation):
    //    ZERO stale window on Non-Meta Node #4, Meta Follower, and Meta Leader!
    let rev_resp = c
        .req(
            reqwest::Method::DELETE,
            meta_follower,
            &format!("/v1/admin/tenants/acme/keys/{acme_key_id}"),
        )
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(rev_resp.status(), 200);

    // Immediately (0ms sleep!) send revoked key to Non-Meta Node #4, Meta Follower, Meta Leader!
    for node in [non_meta, meta_follower, meta_leader] {
        let (st, body) = c
            .query(node, "acme", &acme_key, "SELECT val FROM kv WHERE id = 1")
            .await;
        assert_eq!(
            st, 401,
            "SEC-2 violation: revoked API key MUST be rejected immediately on node {node}, got {st}: {body}"
        );
    }

    // Valid control key still works on Non-Meta Node #4 and smoothly returns to 0-TSO lazy mode!
    for _ in 0..3 {
        let (st, body) = c
            .query(
                non_meta,
                "acme",
                &acme_keep_key,
                "SELECT val FROM kv WHERE id = 1",
            )
            .await;
        assert_eq!(st, 200, "control key should succeed: {body}");
        assert_eq!(body["rows"], json!([["v1"]]));
    }
    let tso_rec_before = c.total_meta_tso_requests();
    for _ in 0..8 {
        let (st, body) = c
            .query(
                non_meta,
                "acme",
                &acme_keep_key,
                "SELECT val FROM kv WHERE id = 1",
            )
            .await;
        assert_eq!(st, 200);
        assert_eq!(body["rows"], json!([["v1"]]));
    }
    assert_eq!(
        c.total_meta_tso_requests(),
        tso_rec_before,
        "Non-Meta Node #4 must return to 0 Meta TSO RTTs after security epoch refresh"
    );

    // 6. IMMEDIATE RBAC PRIVILEGE DOWNGRADE (issued via Non-Meta Node #4!):
    //    Verify both `acme_editor_key` and `oidc_editor_jwt` can INSERT before downgrade...
    let (st, body) = c
        .query(
            non_meta,
            "acme",
            &acme_editor_key,
            "INSERT INTO kv (id, val) VALUES (2, 'by-editor-key')",
        )
        .await;
    assert_eq!(st, 200, "editor API key insert before downgrade failed: {body}");
    let (st, body) = c
        .query(
            non_meta,
            "acme",
            &oidc_editor_jwt,
            "INSERT INTO kv (id, val) VALUES (3, 'by-editor-oidc')",
        )
        .await;
    assert_eq!(st, 200, "editor OIDC JWT insert before downgrade failed: {body}");

    // Warm up editor key & OIDC JWT caches on all 3 roles before downgrade.
    for node in [non_meta, meta_follower, meta_leader] {
        assert_eq!(
            c.query(node, "acme", &acme_editor_key, "SELECT val FROM kv WHERE id = 2")
                .await
                .0,
            200
        );
        assert_eq!(
            c.query(node, "acme", &oidc_editor_jwt, "SELECT val FROM kv WHERE id = 3")
                .await
                .0,
            200
        );
    }

    // Downgrade `editor` role via Non-Meta Node #4: remove INSERT, keep SELECT only!
    let dg_resp = c
        .req(reqwest::Method::POST, non_meta, "/v1/admin/tenants/acme/roles")
        .bearer_auth(admin_tok)
        .json(&json!({
            "name": "editor",
            "grants": [{"database": "*", "table": "*", "privileges": ["select"]}]
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(dg_resp.status(), 200);

    // Immediately (0ms sleep!) verify INSERT is 403 Forbidden for BOTH API key and OIDC JWT on ALL nodes!
    for (idx, node) in [non_meta, meta_follower, meta_leader].into_iter().enumerate() {
        let row_a = 10 + idx;
        let row_b = 20 + idx;
        let (st_k, body_k) = c
            .query(
                node,
                "acme",
                &acme_editor_key,
                &format!("INSERT INTO kv (id, val) VALUES ({row_a}, 'blocked')"),
            )
            .await;
        assert_eq!(
            st_k, 403,
            "SEC-2 violation: downgraded API key INSERT must be 403 immediately on node {node}, got {st_k}: {body_k}"
        );
        let (st_o, body_o) = c
            .query(
                node,
                "acme",
                &oidc_editor_jwt,
                &format!("INSERT INTO kv (id, val) VALUES ({row_b}, 'blocked')"),
            )
            .await;
        assert_eq!(
            st_o, 403,
            "SEC-2 violation: downgraded OIDC JWT INSERT must be 403 immediately on node {node}, got {st_o}: {body_o}"
        );
        // SELECT still succeeds!
        let (st_sel, _) = c
            .query(node, "acme", &oidc_editor_jwt, "SELECT val FROM kv WHERE id = 2")
            .await;
        assert_eq!(st_sel, 200);
    }

    // 7. IMMEDIATE TENANT SUSPENSION + IN-FLIGHT INTERACTIVE TX COMMIT FENCE:
    //    Open an interactive TX on Non-Meta Node #4 and stage a write BEFORE suspending `acme`.
    let beg: Value = c
        .req(reqwest::Method::POST, non_meta, "/v1/tx/begin")
        .header("x-db-tenant", "acme")
        .bearer_auth(&acme_keep_key)
        .json(&json!({}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let tx_id = beg["tx_id"].as_str().unwrap().to_owned();
    let staged = c
        .req(reqwest::Method::POST, non_meta, "/v1/query")
        .header("x-db-tenant", "acme")
        .header("x-tx-id", &tx_id)
        .bearer_auth(&acme_keep_key)
        .json(&json!({"sql": "INSERT INTO kv (id, val) VALUES (99, 'must-not-commit')"}))
        .send()
        .await
        .unwrap();
    assert_eq!(staged.status(), 200);

    // Suspend tenant `acme` on Meta Leader.
    let susp_resp = c
        .req(reqwest::Method::PATCH, meta_leader, "/v1/admin/tenants/acme")
        .bearer_auth(admin_tok)
        .json(&json!({"status": "suspended"}))
        .send()
        .await
        .unwrap();
    assert_eq!(susp_resp.status(), 200);

    // Immediately attempt `/v1/tx/commit` on Non-Meta Node #4 -> MUST fail closed (403)!
    let commit_resp = c
        .req(reqwest::Method::POST, non_meta, "/v1/tx/commit")
        .header("x-db-tenant", "acme")
        .header("x-tx-id", &tx_id)
        .bearer_auth(&acme_keep_key)
        .json(&json!({"tx_id": tx_id}))
        .send()
        .await
        .unwrap();
    assert_eq!(
        commit_resp.status(),
        403,
        "SEC-2 violation: suspended tenant in-flight /v1/tx/commit must be blocked immediately"
    );

    // Immediately (0ms sleep!) verify reads on ALL 3 roles return 403 TenantSuspended!
    for node in [non_meta, meta_follower, meta_leader] {
        let (st, body) = c
            .query(
                node,
                "acme",
                &acme_keep_key,
                "SELECT val FROM kv WHERE id = 1",
            )
            .await;
        assert_eq!(
            st, 403,
            "SEC-2 violation: suspended tenant query must be blocked immediately on node {node}, got {st}: {body}"
        );
    }

    // Resume tenant `acme` and confirm row 99 never committed!
    let res_resp = c
        .req(reqwest::Method::PATCH, meta_leader, "/v1/admin/tenants/acme")
        .bearer_auth(admin_tok)
        .json(&json!({"status": "active"}))
        .send()
        .await
        .unwrap();
    assert_eq!(res_resp.status(), 200);
    let (st, body) = c
        .query(
            non_meta,
            "acme",
            &acme_keep_key,
            "SELECT val FROM kv WHERE id = 99",
        )
        .await;
    assert_eq!(st, 200);
    assert_eq!(body["rows"], json!([]), "blocked tx must not have committed");

    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn native_multiraft_partitioned_peer_lease_expiry_and_fail_closed() {
    let admin_tok = "native-part-adm";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let c = FourNodeCluster::start(auth, None, 10_000).await;
    let lease_ttl = Duration::from_millis(500);
    for id in 1..=4u64 {
        c.running[&id].cluster.set_meta_lease_ttl(lease_ttl);
    }
    let (meta_leader, _) = c.meta_leader_and_follower();
    let non_meta: u64 = 4;

    // 1. Provision tenant `part_t`, create table, seed row, and warm up Non-Meta Node #4.
    let created: Value = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "part_t"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key1 = created["initial_api_key"].as_str().unwrap().to_owned();
    let get_t: Value = c
        .req(reqwest::Method::GET, meta_leader, "/v1/admin/tenants/part_t")
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key1_id = get_t["api_keys"][0]["key_id"].as_str().unwrap().to_owned();

    assert_eq!(
        c.query(
            meta_leader,
            "part_t",
            &key1,
            "CREATE TABLE secret_kv (id BIGINT PRIMARY KEY, val VARCHAR(64))"
        )
        .await
        .0,
        200
    );
    assert_eq!(
        c.query(
            meta_leader,
            "part_t",
            &key1,
            "INSERT INTO secret_kv (id, val) VALUES (1, 'classified')"
        )
        .await
        .0,
        200
    );

    // Warm up Non-Meta Node #4 and verify valid lease + 0-TSO lazy reads.
    for _ in 0..3 {
        let (st, body) = c
            .query(
                non_meta,
                "part_t",
                &key1,
                "SELECT val FROM secret_kv WHERE id = 1",
            )
            .await;
        assert_eq!(st, 200);
        assert_eq!(body["rows"], json!([["classified"]]));
    }
    // Force a fresh lease renewal under the 500ms TTL right before partitioning!
    let lease_before = c.running[&non_meta].cluster.renew_meta_lease().await.unwrap();
    assert!(lease_before.leased_until.is_some());
    let cat_ver = lease_before.catalog_version;
    assert!(
        c.running[&non_meta]
            .cluster
            .is_meta_lease_valid_for_catalog(cat_ver)
    );

    // 2. Partition Non-Meta Node #4 bilaterally from Meta Nodes {1, 2, 3} by pointing their
    //    internal peer routes at a closed loopback port (simulating real network isolation).
    let dead_port = reserve_port();
    let orig_nodes: BTreeMap<u64, Node> = c
        .spec
        .nodes
        .iter()
        .map(|n| (n.id, n.clone()))
        .collect();
    for id in 1..=3u64 {
        let mut dead_n4 = orig_nodes[&non_meta].clone();
        dead_n4.internal = format!("http://{dead_port}");
        c.running[&id].cluster.net.set_node(dead_n4);

        let mut dead_meta = orig_nodes[&id].clone();
        dead_meta.internal = format!("http://{dead_port}");
        c.running[&non_meta].cluster.net.set_node(dead_meta);
    }

    // 3. Revoke `key1` on Meta Leader while Node #4 is partitioned!
    //    Meta Leader MUST wait past Node #4's lease expiry before returning 200 OK!
    let t_rev = Instant::now();
    let rev_resp = c
        .req(
            reqwest::Method::DELETE,
            meta_leader,
            &format!("/v1/admin/tenants/part_t/keys/{key1_id}"),
        )
        .bearer_auth(admin_tok)
        .send()
        .await
        .unwrap();
    assert_eq!(rev_resp.status(), 200);
    let rev_elapsed = t_rev.elapsed();
    assert!(
        rev_elapsed >= Duration::from_millis(300),
        "Meta Leader must wait for partitioned peer's bounded lease expiry (elapsed={rev_elapsed:?})"
    );

    // 4. Immediately upon revoke returning 200 OK, partitioned Node #4's local monotonic
    //    lease MUST already be expired and Node #4 MUST FAIL CLOSED (never return 200)!
    assert!(
        !c.running[&non_meta]
            .cluster
            .is_meta_lease_valid_for_catalog(cat_ver),
        "partitioned node's bounded lease MUST have expired before revoke returned"
    );
    let (st_part, body_part) = c
        .query(
            non_meta,
            "part_t",
            &key1,
            "SELECT val FROM secret_kv WHERE id = 1",
        )
        .await;
    assert_ne!(
        st_part, 200,
        "SEC-2 violation: partitioned node MUST fail closed after lease expiry, never serve stale auth/data: {body_part}"
    );

    // 5. Heal the partition -> revoked key is immediately rejected with 401, and a new key succeeds!
    for id in 1..=3u64 {
        c.running[&id]
            .cluster
            .net
            .set_node(orig_nodes[&non_meta].clone());
        c.running[&non_meta]
            .cluster
            .net
            .set_node(orig_nodes[&id].clone());
    }

    let (st_healed, body_healed) = c
        .query(
            non_meta,
            "part_t",
            &key1,
            "SELECT val FROM secret_kv WHERE id = 1",
        )
        .await;
    assert_eq!(
        st_healed, 401,
        "after partition heal, revoked key MUST return 401 on Node #4, got {st_healed}: {body_healed}"
    );

    let key2_resp: Value = c
        .req(
            reqwest::Method::POST,
            meta_leader,
            "/v1/admin/tenants/part_t/keys",
        )
        .bearer_auth(admin_tok)
        .json(&json!({"role": "read_write"}))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let key2 = key2_resp["api_key"].as_str().unwrap().to_owned();
    let (st_ok, body_ok) = c
        .query(
            non_meta,
            "part_t",
            &key2,
            "SELECT val FROM secret_kv WHERE id = 1",
        )
        .await;
    assert_eq!(st_ok, 200, "fresh key after heal should succeed: {body_ok}");
    assert_eq!(body_ok["rows"], json!([["classified"]]));

    c.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn native_security_rpc_enforces_hmac_and_handles_legacy_404_peer() {
    let admin_tok = "native-compat-adm";
    let auth = AuthConfig {
        auth_enabled: true,
        admin_token: Some(admin_tok.into()),
    };
    let c = FourNodeCluster::start(auth, None, 10_000).await;
    let (meta_leader, _) = c.meta_leader_and_follower();
    let non_meta: u64 = 4;

    // 1. Direct unauthenticated POST to internal `/internal/v1/security` MUST be rejected with 403!
    let internal_url = format!(
        "{}{}",
        c.spec.node(meta_leader).unwrap().internal,
        simpledb_server::native::INTERNAL_SECURITY_PATH
    );
    let rogue_client = reqwest::Client::builder()
        .http2_prior_knowledge()
        .build()
        .unwrap();
    let rogue_resp = rogue_client
        .post(&internal_url)
        .body(b"forged-payload".to_vec())
        .send()
        .await
        .unwrap();
    assert_eq!(
        rogue_resp.status(),
        StatusCode::FORBIDDEN,
        "unauthenticated POST to /internal/v1/security must return 403 Forbidden"
    );

    // 2. Public SQL endpoint MUST NOT expose `/internal/v1/security` (404 Not Found).
    let pub_resp = c
        .req(
            reqwest::Method::POST,
            meta_leader,
            simpledb_server::native::INTERNAL_SECURITY_PATH,
        )
        .send()
        .await
        .unwrap();
    assert_eq!(pub_resp.status(), StatusCode::NOT_FOUND);

    // 3. Legacy 404 peer handling during rolling upgrade: point Node #4's internal endpoint
    //    on Meta Leader at a minimal Axum server without `/internal/v1/security` (returns 404).
    //    Verify a security mutation completes quickly WITHOUT waiting for a 2s lease timeout!
    let legacy_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let legacy_addr = legacy_listener.local_addr().unwrap();
    let legacy_srv = tokio::spawn(async move {
        let _ = axum::serve(legacy_listener, Router::new()).await;
    });

    let orig_n4 = c.spec.node(non_meta).unwrap().clone();
    let mut legacy_n4 = orig_n4.clone();
    legacy_n4.internal = format!("http://{legacy_addr}");
    c.running[&meta_leader].cluster.net.set_node(legacy_n4);

    // Use a large 4s lease TTL so if 404 fallback did NOT short-circuit, this would take >= 4s!
    c.running[&meta_leader]
        .cluster
        .set_meta_lease_ttl(Duration::from_secs(4));

    let t0 = Instant::now();
    let created = c
        .req(reqwest::Method::POST, meta_leader, "/v1/admin/tenants")
        .bearer_auth(admin_tok)
        .json(&json!({"slug": "legacy_compat_t"}))
        .send()
        .await
        .unwrap();
    assert_eq!(created.status(), 201);
    let elapsed = t0.elapsed();
    assert!(
        elapsed < Duration::from_secs(2),
        "legacy 404 peer must short-circuit without stalling for 4s lease TTL (elapsed={elapsed:?})"
    );

    c.running[&meta_leader].cluster.net.set_node(orig_n4);
    legacy_srv.abort();
    c.shutdown().await;
}
