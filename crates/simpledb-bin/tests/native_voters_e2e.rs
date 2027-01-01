use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use serde_json::{Value, json};
use simpledb_catalog::native::membership::{Intent, Phase, Request};
use simpledb_common::config::{AuthConfig, ObjectStoreConfig, S3Config};
use simpledb_common::native::{
    ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, Identity, META, Node, Placement,
};
use simpledb_server::ServerOptions;
use simpledb_server::native::{
    self, Options, Running,
    membership::{Administration, administer},
};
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

fn build_spec(voters: usize, stream_count: usize, placement: Placement) -> (ClusterSpec, BTreeMap<u64, SocketAddr>) {
    let mut spec =
        ClusterSpec::parse(include_bytes!("../../../deploy/native/cluster.example.json")).unwrap();
    spec.voters = voters;
    spec.placement = placement;
    spec.dr.interval_ms = 200;
    spec.dr.reserve_disk_bytes = 1 << 20;
    let mut sql_addrs = BTreeMap::new();
    spec.nodes = (1..=voters as u64)
        .map(|id| {
            let internal_addr = reserve_port();
            let sql_addr = reserve_port();
            sql_addrs.insert(id, sql_addr);
            Node {
                id,
                store_id: Uuid::new_v4(),
                host: format!("db-{id}"),
                zone: Some(format!("zone-{id}")),
                sql: format!("http://{sql_addr}"),
                internal: format!("http://{internal_addr}"),
                peer_cert_sha256: None,
                meta: true,
                data: true,
            }
        })
        .collect();
    let all_voters: Vec<u64> = (1..=voters as u64).collect();
    spec.meta = all_voters.clone();
    spec.streams = (0..stream_count)
        .map(|i| {
            let rotated: Vec<u64> = (0..voters)
                .map(|k| ((i + k) % voters) as u64 + 1)
                .collect();
            (format!("ls-{i}"), rotated)
        })
        .collect();
    spec.default_cell = "ls-0".into();
    spec.validate().unwrap();
    (spec, sql_addrs)
}

async fn sql_query_retry(
    client: &reqwest::Client,
    identity: Identity,
    urls: &[String],
    sql: &str,
) -> Value {
    let mut last_err = String::new();
    let res = timeout(Duration::from_secs(25), async {
        loop {
            for url in urls {
                match client
                    .post(format!("{url}/v1/query"))
                    .header(HEADER_CLUSTER, identity.cluster_uuid.to_string())
                    .header(HEADER_GENERATION, identity.generation.to_string())
                    .json(&json!({ "sql": sql }))
                    .send()
                    .await
                {
                    Ok(resp) => {
                        let status = resp.status();
                        let text = resp.text().await.unwrap_or_default();
                        if status.is_success()
                            && let Ok(v) = serde_json::from_str::<Value>(&text)
                        {
                            return v;
                        }
                        last_err = format!("{url} -> {status}: {text}");
                    }
                    Err(e) => {
                        last_err = format!("{url} -> transport err: {e}");
                    }
                }
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await;
    match res {
        Ok(v) => v,
        Err(_) => panic!("SQL query timed out: {sql} (last: {last_err})"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_voter_native_cluster_bootstrap_sql_ddl_dml_and_restart_recovery() {
    let (s3_endpoint, s3_task) = start_mock_s3().await;
    let (spec, sql_addrs) = build_spec(1, 2, Placement::PreferZone);
    let spec = Arc::new(spec);
    let data_root = tempfile::tempdir().unwrap();
    let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
        bucket: "simpledb-voters-1-test".into(),
        prefix: format!("cluster-{}", Uuid::new_v4().simple()),
        region: "us-east-1".into(),
        endpoint: Some(s3_endpoint),
        access_key_id: Some("test-ak".into()),
        secret_access_key: Some("test-sk".into()),
        enable_virtual_host_style: false,
    }))
    .unwrap();

    let key = vec![41u8; 32];
    let node_dir = data_root.path().join("node-1");
    let running = native::start_with_store(
        Options {
            spec: spec.clone(),
            dir: node_dir.clone(),
            node: 1,
            bootstrap: true,
            internal_bind: None,
            key: key.clone(),
            tls: None,
        },
        obj_store.clone(),
    )
    .await
    .unwrap();

    // Wait for Meta bootstrap + initial DR baseline publication on the 1-voter node.
    timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(r) = running.cluster.recovery().await
                && r.active.is_some()
                && r.ready.is_some()
            {
                break;
            }
            sleep(Duration::from_millis(60)).await;
        }
    })
    .await
    .expect("1-voter cluster must publish initial DR baseline without deadlocking");

    let sql_handle = simpledb_router::native::http::start_with_options(
        &running,
        Some(sql_addrs[&1]),
        None,
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    let client = reqwest::Client::builder()
        .no_gzip()
        .no_zstd()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    let url = vec![spec.nodes[0].sql.clone()];

    // Verify Raft voter configuration on all groups is [1].
    let info = running.cluster.info();
    assert_eq!(info.groups.len(), 3, "expected META + ls-0 + ls-1");
    for g in &info.groups {
        assert_eq!(g.voters, vec![1], "group {} must have 1 voter", g.group);
        assert!(g.is_leader(), "sole voter must be serving leader");
    }

    // Wait for SQL readiness and exercise DDL + INSERT + SELECT + UPDATE + TX + DELETE.
    let id = spec.identity;
    sql_query_retry(
        &client,
        id,
        &url,
        "CREATE TABLE items (id BIGINT PRIMARY KEY, name VARCHAR(64), qty BIGINT)",
    )
    .await;
    sql_query_retry(
        &client,
        id,
        &url,
        "INSERT INTO items (id, name, qty) VALUES (1, 'alpha', 10), (2, 'beta', 20)",
    )
    .await;
    let rows =
        sql_query_retry(&client, id, &url, "SELECT id, name, qty FROM items ORDER BY id").await;
    assert_eq!(rows["rows"], json!([[1, "alpha", 10], [2, "beta", 20]]));

    sql_query_retry(&client, id, &url, "UPDATE items SET qty = qty + 5 WHERE id = 1").await;
    sql_query_retry(&client, id, &url, "DELETE FROM items WHERE id = 2").await;
    let after = sql_query_retry(&client, id, &url, "SELECT id, qty FROM items ORDER BY id").await;
    assert_eq!(after["rows"], json!([[1, 15]]));

    // Verify graceful prepare_exit completes promptly on 1-voter cluster (no 10s transfer wait!).
    let t0 = Instant::now();
    running.cluster.prepare_exit().await;
    assert!(
        t0.elapsed() < Duration::from_secs(3),
        "1-voter prepare_exit took {:?}; must not wait for nonexistent peer transfer",
        t0.elapsed()
    );
    running.shutdown().await;
    let _ = sql_handle.await;

    // Cold restart from persisted store (`bootstrap: false`) and verify durability + new writes.
    // Wait briefly if a just-closed HTTP worker is still dropping its `Arc<Cluster>` volume lock.
    let reopened = timeout(Duration::from_secs(5), async {
        loop {
            match native::start_with_store(
                Options {
                    spec: spec.clone(),
                    dir: node_dir.clone(),
                    node: 1,
                    bootstrap: false,
                    internal_bind: None,
                    key: key.clone(),
                    tls: None,
                },
                obj_store.clone(),
            )
            .await
            {
                Ok(r) => break r,
                Err(simpledb_common::DbError::Storage(msg)) if msg.contains("lock acquisition") => {
                    sleep(Duration::from_millis(50)).await;
                }
                Err(e) => panic!("unexpected 1-voter restart error: {e}"),
            }
        }
    })
    .await
    .expect("1-voter volume lock should release promptly after shutdown");
    let sql_handle2 = simpledb_router::native::http::start_with_options(
        &reopened,
        Some(sql_addrs[&1]),
        None,
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();

    let recovered =
        sql_query_retry(&client, id, &url, "SELECT id, name, qty FROM items ORDER BY id").await;
    assert_eq!(recovered["rows"], json!([[1, "alpha", 15]]));
    sql_query_retry(
        &client,
        id,
        &url,
        "INSERT INTO items (id, name, qty) VALUES (3, 'gamma', 30)",
    )
    .await;
    let final_rows =
        sql_query_retry(&client, id, &url, "SELECT id, qty FROM items ORDER BY id").await;
    assert_eq!(final_rows["rows"], json!([[1, 15], [3, 30]]));

    reopened.shutdown().await;
    let _ = sql_handle2.await;
    s3_task.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn five_voter_native_cluster_survives_two_simultaneous_node_failures_and_drain() {
    let (s3_endpoint, s3_task) = start_mock_s3().await;
    let (spec, sql_addrs) = build_spec(5, 2, Placement::RequireThreeZones);
    let spec = Arc::new(spec);
    let data_root = tempfile::tempdir().unwrap();
    let obj_store = ObjectStoreClient::new(&ObjectStoreConfig::S3(S3Config {
        bucket: "simpledb-voters-5-test".into(),
        prefix: format!("cluster-{}", Uuid::new_v4().simple()),
        region: "us-east-1".into(),
        endpoint: Some(s3_endpoint),
        access_key_id: Some("test-ak".into()),
        secret_access_key: Some("test-sk".into()),
        enable_virtual_host_style: false,
    }))
    .unwrap();

    let key = vec![55u8; 32];
    let mut running: BTreeMap<u64, Running> = BTreeMap::new();
    let mut sql_handles: BTreeMap<u64, tokio::task::JoinHandle<simpledb_common::DbResult<()>>> =
        BTreeMap::new();

    for id in 1..=5u64 {
        let svc = native::start_with_store(
            Options {
                spec: spec.clone(),
                dir: data_root.path().join(format!("node-{id}")),
                node: id,
                bootstrap: true,
                internal_bind: None,
                key: key.clone(),
                tls: None,
            },
            obj_store.clone(),
        )
        .await
        .unwrap();
        let h = simpledb_router::native::http::start_with_options(
            &svc,
            Some(sql_addrs[&id]),
            None,
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        running.insert(id, svc);
        sql_handles.insert(id, h);
    }

    // Wait for initial 5-voter DR baseline publication across META + ls-0 + ls-1.
    timeout(Duration::from_secs(30), async {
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
    .expect("5-voter cluster must bootstrap and publish initial baseline");

    // Verify all 5 voters are active on META and data groups.
    let info1 = running[&1].cluster.info();
    assert_eq!(info1.groups.len(), 3);
    for g in &info1.groups {
        assert_eq!(g.voters.len(), 5, "group {} must have 5 voters", g.group);
    }

    // Drain on a 5-node 5-voter cluster MUST be rejected (`nodes.len() <= 5`).
    let dir_now = running[&1].cluster.directory().await.unwrap();
    let reject_drain = administer(
        &running[&1].cluster.net,
        Administration::Submit {
            request: Request {
                job: Uuid::new_v4(),
                expected: dir_now.fleet.revision,
                intent: Intent::Drain(5),
            },
            preview: true,
        },
    )
    .await;
    assert!(
        reject_drain.is_err(),
        "draining node 5 on a 5-node 5-voter cluster must be rejected"
    );

    let client = reqwest::Client::builder()
        .no_gzip()
        .no_zstd()
        .pool_max_idle_per_host(0)
        .build()
        .unwrap();
    let all_urls: Vec<String> = (1..=5u64)
        .map(|id| spec.node(id).unwrap().sql.clone())
        .collect();

    // Create table and write initial rows with all 5 voters healthy.
    let id = spec.identity;
    sql_query_retry(
        &client,
        id,
        &all_urls,
        "CREATE TABLE ledger (id BIGINT PRIMARY KEY, val VARCHAR(64))",
    )
    .await;
    sql_query_retry(
        &client,
        id,
        &all_urls,
        "INSERT INTO ledger (id, val) VALUES (1, 'before-1'), (2, 'before-2'), (3, 'before-3')",
    )
    .await;
    let initial =
        sql_query_retry(&client, id, &all_urls, "SELECT id, val FROM ledger ORDER BY id").await;
    assert_eq!(
        initial["rows"],
        json!([[1, "before-1"], [2, "before-2"], [3, "before-3"]])
    );

    // Identify the current Meta leader + a second node, and STOP BOTH SIMULTANEOUSLY!
    let meta_leader = (1..=5u64)
        .find(|id| {
            running[id]
                .cluster
                .net
                .peer(META)
                .is_some_and(|p| p.status().is_leader())
        })
        .unwrap_or(1);
    let second_victim = if meta_leader == 5 { 4 } else { 5 };
    let victims = [meta_leader, second_victim];

    for vid in victims {
        running.remove(&vid).unwrap().shutdown().await;
        if let Some(h) = sql_handles.remove(&vid) {
            let _ = h.await;
        }
    }

    // Remaining 3/5 quorum nodes MUST elect leaders and continue serving BOTH reads and writes!
    let survivors: Vec<u64> = running.keys().copied().collect();
    assert_eq!(survivors.len(), 3);
    let survivor_urls: Vec<String> = survivors
        .iter()
        .map(|id| spec.node(*id).unwrap().sql.clone())
        .collect();

    let during_outage_read =
        sql_query_retry(&client, id, &survivor_urls, "SELECT id, val FROM ledger ORDER BY id")
            .await;
    assert_eq!(
        during_outage_read["rows"],
        json!([[1, "before-1"], [2, "before-2"], [3, "before-3"]])
    );

    // Commit new writes + UPDATE while 2 of 5 voters are simultaneously offline!
    sql_query_retry(
        &client,
        id,
        &survivor_urls,
        "INSERT INTO ledger (id, val) VALUES (4, 'under-2-failures'), (5, 'quorum-3-of-5')",
    )
    .await;
    sql_query_retry(
        &client,
        id,
        &survivor_urls,
        "UPDATE ledger SET val = 'updated-under-2-failures' WHERE id = 1",
    )
    .await;
    let during_outage_after =
        sql_query_retry(&client, id, &survivor_urls, "SELECT id, val FROM ledger ORDER BY id")
            .await;
    assert_eq!(
        during_outage_after["rows"],
        json!([
            [1, "updated-under-2-failures"],
            [2, "before-2"],
            [3, "before-3"],
            [4, "under-2-failures"],
            [5, "quorum-3-of-5"]
        ])
    );

    // Bring both stopped nodes back online and verify full 5-node recovery.
    for vid in victims {
        let svc = native::start_with_store(
            Options {
                spec: spec.clone(),
                dir: data_root.path().join(format!("node-{vid}")),
                node: vid,
                bootstrap: false,
                internal_bind: None,
                key: key.clone(),
                tls: None,
            },
            obj_store.clone(),
        )
        .await
        .unwrap();
        let h = simpledb_router::native::http::start_with_options(
            &svc,
            Some(sql_addrs[&vid]),
            None,
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        running.insert(vid, svc);
        sql_handles.insert(vid, h);
    }

    // Verify recovered node serves the writes committed while it was offline.
    let recovered_url = vec![spec.node(meta_leader).unwrap().sql.clone()];
    let recovered_rows =
        sql_query_retry(&client, id, &recovered_url, "SELECT COUNT(*) FROM ledger").await;
    assert_eq!(recovered_rows["rows"], json!([[5]]));

    // Wait until all 5 nodes are caught up and healthy before testing Join(6) + Drain(5) preview.
    timeout(Duration::from_secs(25), async {
        loop {
            let mut ok = true;
            for id in 1..=5u64 {
                let info = running[&id].cluster.info();
                if !info.sql_ready
                    || info.groups.len() != 3
                    || info.groups.iter().any(|g| g.leader == 0 || g.fault.is_some())
                {
                    ok = false;
                    break;
                }
            }
            if ok {
                break;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("all 5 nodes must recover healthy");

    // Register a 6th node via Join (preview=false), verify membership Join reaches Phase::Completed,
    // and then verify Drain(5) preview succeeds on the 6-node 5-voter cluster (replacing 5 -> 6).
    let n6_internal = reserve_port();
    let n6_sql = reserve_port();
    let node6 = Node {
        id: 6,
        store_id: Uuid::new_v4(),
        host: "db-6".into(),
        zone: Some("zone-6".into()),
        sql: format!("http://{n6_sql}"),
        internal: format!("http://{n6_internal}"),
        peer_cert_sha256: None,
        meta: true,
        data: true,
    };
    let dir_before_join = running[&1].cluster.directory().await.unwrap();
    let join_job_id = Uuid::new_v4();
    let join_rep = administer(
        &running[&1].cluster.net,
        Administration::Submit {
            request: Request {
                job: join_job_id,
                expected: dir_before_join.fleet.revision,
                intent: Intent::Join(node6.clone()),
            },
            preview: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(join_rep.job.unwrap().phase, Phase::Joining);

    // Start node 6 joining the 5-voter cluster and wait for Join to complete.
    let contacts: Vec<Node> = spec.nodes.clone();
    let svc6 = native::join_with_store(
        Options {
            spec: spec.clone(),
            dir: data_root.path().join("node-6"),
            node: 6,
            bootstrap: false,
            internal_bind: None,
            key: key.clone(),
            tls: None,
        },
        obj_store.clone(),
        &contacts,
    )
    .await
    .unwrap();
    let h6 = simpledb_router::native::http::start_with_options(
        &svc6,
        Some(n6_sql),
        None,
        AuthConfig::default(),
        ServerOptions::default(),
    )
    .await
    .unwrap();
    running.insert(6, svc6);
    sql_handles.insert(6, h6);

    timeout(Duration::from_secs(30), async {
        loop {
            let st = administer(
                &running[&1].cluster.net,
                Administration::Status(Some(join_job_id)),
            )
            .await
            .unwrap();
            if st.job.is_some_and(|j| j.phase == Phase::Completed) {
                break;
            }
            sleep(Duration::from_millis(120)).await;
        }
    })
    .await
    .expect("node 6 Join must complete on 5-voter cluster");

    // Now run a REAL live Drain(5) replacing node 5 -> node 6 across ls-0, ls-1, and META!
    let dir_after_join = running[&1].cluster.directory().await.unwrap();
    assert_eq!(dir_after_join.nodes.len(), 6);
    let drain_job_id = Uuid::new_v4();
    let drain_rep = administer(
        &running[&1].cluster.net,
        Administration::Submit {
            request: Request {
                job: drain_job_id,
                expected: dir_after_join.fleet.revision,
                intent: Intent::Drain(5),
            },
            preview: false,
        },
    )
    .await
    .unwrap();
    assert_eq!(drain_rep.job.unwrap().changes.len(), 3);

    timeout(Duration::from_secs(60), async {
        loop {
            let st = administer(
                &running[&1].cluster.net,
                Administration::Status(Some(drain_job_id)),
            )
            .await
            .unwrap();
            if st.job.as_ref().is_some_and(|j| j.phase == Phase::Completed) {
                assert!(st.directory.fleet.retired.contains_key(&5));
                assert!(!st.directory.nodes.contains_key(&5));
                assert_eq!(st.directory.nodes.len(), 5);
                for p in st.directory.placements.values() {
                    assert_eq!(p.peers.len(), 5);
                    assert!(p.peers.values().any(|&n| n == 6));
                    assert!(!p.peers.values().any(|&n| n == 5));
                }
                break;
            }
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .expect("live Drain(5) -> Replace(5 -> 6) must complete cleanly on 5-voter cluster");

    // Verify reads & writes succeed via newly joined node 6 after node 5 is retired!
    let node6_urls = vec![format!("http://{n6_sql}")];
    sql_query_retry(
        &client,
        id,
        &node6_urls,
        "INSERT INTO ledger (id, val) VALUES (6, 'after-drain-to-node6')",
    )
    .await;
    let final_rows = sql_query_retry(&client, id, &node6_urls, "SELECT COUNT(*) FROM ledger").await;
    assert_eq!(final_rows["rows"], json!([[6]]));

    for (_, svc) in running {
        svc.shutdown().await;
    }
    for (_, h) in sql_handles {
        let _ = h.await;
    }
    s3_task.abort();
}
