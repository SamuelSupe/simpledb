//! End-to-end integration tests for P1-3B: `Mode::Strict` single-shard `FastWriteOp`
//! (`Insert`, hot-key folded `AtomicUpdate`, and `InsertBatch`) with full zero-loss
//! S3 DR archive protection, offline replay + `audit_archive`, `INV-EC-1`, and
//! strict `Protocol::AsyncOneRtt` (`BUG-C1`) prohibition.
use axum::{
    Router,
    body::Bytes,
    extract::{Path, Query, State},
    http::{HeaderMap, HeaderValue, StatusCode, header},
    response::{IntoResponse, Response},
    routing::get,
};
use serde_json::{Value, json};
use simpledb_common::{
    config::{AuthConfig, ObjectStoreConfig, S3Config},
    native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, Mode},
};
use simpledb_router::native::{Changes, TxnRouter};
use simpledb_server::{
    ServerOptions,
    native::{self, Options, inspect_archive_with_store, replay_archive_with_store},
};
use simpledb_storage::{
    ObjectStoreClient, WriteOp,
    engine::native::transaction::{Protocol, Step, audit_archive},
};
use std::{
    collections::{BTreeMap, HashMap},
    net::{SocketAddr, TcpListener},
    sync::{
        Arc, RwLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::time::{sleep, timeout};

fn reserve_port() -> SocketAddr {
    let l = TcpListener::bind("127.0.0.1:0").unwrap();
    l.local_addr().unwrap()
}

#[derive(Default)]
struct MockS3 {
    objects: RwLock<BTreeMap<String, (Bytes, String)>>,
    seq: AtomicU64,
    freeze_puts: AtomicBool,
    put_attempts_while_frozen: AtomicU64,
}
impl MockS3 {
    fn next_etag(&self) -> String {
        let n = self.seq.fetch_add(1, Ordering::Relaxed) + 1;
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
        resp.headers_mut()
            .insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
        return resp;
    }
    let mut resp = (StatusCode::OK, data.clone()).into_response();
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn s3_head(State(s3): State<Arc<MockS3>>, Path(key): Path<String>) -> Response {
    let guard = s3.objects.read().unwrap();
    let Some((data, etag)) = guard.get(&key) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let mut resp = StatusCode::OK.into_response();
    resp.headers_mut().insert(
        header::CONTENT_LENGTH,
        HeaderValue::from_str(&data.len().to_string()).unwrap(),
    );
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(etag).unwrap());
    resp
}

async fn s3_put(
    State(s3): State<Arc<MockS3>>,
    Path(key): Path<String>,
    h: HeaderMap,
    body: Bytes,
) -> Response {
    if s3.freeze_puts.load(Ordering::Acquire) {
        s3.put_attempts_while_frozen.fetch_add(1, Ordering::Relaxed);
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    }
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
    resp.headers_mut()
        .insert(header::ETAG, HeaderValue::from_str(&etag).unwrap());
    resp
}

async fn s3_delete(State(s3): State<Arc<MockS3>>, Path(key): Path<String>) -> Response {
    s3.objects.write().unwrap().remove(&key);
    StatusCode::NO_CONTENT.into_response()
}

struct StrictCluster {
    dir: tempfile::TempDir,
    spec: Arc<ClusterSpec>,
    s3: Arc<MockS3>,
    obj_store: ObjectStoreClient,
    running: BTreeMap<u64, native::Running>,
    sql_handles: Vec<tokio::task::JoinHandle<simpledb_common::DbResult<()>>>,
    urls: BTreeMap<u64, String>,
    cid: String,
    generation: String,
    s3_handle: tokio::task::JoinHandle<()>,
}

impl StrictCluster {
    async fn start() -> Self {
        let s3 = Arc::new(MockS3::default());
        let s3_addr = reserve_port();
        let s3_router = Router::new()
            .route("/bucket", get(s3_list))
            .route("/bucket/", get(s3_list))
            .route(
                "/bucket/{*key}",
                get(s3_get).head(s3_head).put(s3_put).delete(s3_delete),
            )
            .with_state(s3.clone());
        let s3_listener = tokio::net::TcpListener::bind(s3_addr).await.unwrap();
        let s3_handle = tokio::spawn(async move {
            let _ = axum::serve(s3_listener, s3_router).await;
        });

        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        spec.nodes.truncate(3);
        spec.dr.mode = Mode::Strict;
        spec.dr.interval_ms = 2;
        spec.dr.root = "s3://bucket/strict-fast-write".into();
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
            prefix: "strict-fast-write".into(),
            region: "us-east-1".into(),
            endpoint: Some(format!("http://{s3_addr}")),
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
                key: vec![61; 32],
                tls: None,
            };
            running.insert(
                id,
                native::start_with_store(opts, obj_store.clone())
                    .await
                    .unwrap(),
            );
        }
        timeout(Duration::from_secs(30), async {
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
        .expect("strict cluster baseline ready");

        let mut sql_handles = Vec::new();
        let mut urls = BTreeMap::new();
        for id in 1..=2u64 {
            let h = simpledb_router::native::http::start_with_options(
                &running[&id],
                Some(sql_addrs[&id]),
                None,
                AuthConfig::default(),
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
                if r1.as_ref().is_ok_and(|r| r.status() == 200)
                    && r2.as_ref().is_ok_and(|r| r.status() == 200)
                {
                    break;
                }
                sleep(Duration::from_millis(80)).await;
            }
        })
        .await
        .expect("strict SQL endpoints ready");

        Self {
            dir,
            spec,
            s3,
            obj_store,
            running,
            sql_handles,
            urls,
            cid,
            generation,
            s3_handle,
        }
    }

    /// Shut down ALL cluster nodes and wipe their local directories while keeping
    /// MockS3 alive so DR replay runs strictly from S3 archive alone.
    async fn destroy_cluster_keep_s3(
        self,
    ) -> (Arc<ClusterSpec>, ObjectStoreClient, tokio::task::JoinHandle<()>) {
        for h in self.sql_handles {
            h.abort();
        }
        for (_, r) in self.running {
            r.shutdown().await;
        }
        drop(self.dir);
        (self.spec, self.obj_store, self.s3_handle)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn strict_mode_fast_write_ops_preserve_zero_loss_dr_and_forbid_async_1rtt() {
    let cl = StrictCluster::start().await;
    let mut dh = reqwest::header::HeaderMap::new();
    dh.insert(HEADER_CLUSTER, cl.cid.parse().unwrap());
    dh.insert(HEADER_GENERATION, cl.generation.parse().unwrap());
    let http = reqwest::Client::builder()
        .default_headers(dh)
        .build()
        .unwrap();
    let u1 = cl.urls[&1].clone();
    let u2 = cl.urls[&2].clone();

    let query = |url: String, no_receipt: bool, body: Value| {
        let http = http.clone();
        async move {
            let mut req = http.post(format!("{url}/v1/query")).json(&body);
            if no_receipt {
                req = req.header("x-db-no-receipt", "1");
            }
            req.send().await.unwrap()
        }
    };

    // 1. Create a single-shard table (`kv_single`) and a multi-shard HASH partitioned table (`kv_multi`).
    assert_eq!(
        query(
            u1.clone(),
            false,
            json!({"sql": "CREATE TABLE kv_single (id INT PRIMARY KEY, cnt BIGINT, label VARCHAR(64))"})
        )
        .await
        .status(),
        200
    );
    assert_eq!(
        query(
            u1.clone(),
            false,
            json!({"sql": "CREATE TABLE kv_multi (id INT PRIMARY KEY, v INT) PARTITION BY HASH (id) PARTITIONS 3"})
        )
        .await
        .status(),
        200
    );

    // Wait briefly so meta leases on both ingress nodes reflect the new catalog version.
    for id in [1u64, 2] {
        let _ = cl.running[&id].cluster.renew_meta_lease().await;
    }

    // 2. Single-shard FastWriteOp::Insert (both default auto-receipt & x-db-no-receipt).
    for i in 1..=6i64 {
        let url = if i % 2 == 0 { u2.clone() } else { u1.clone() };
        let r = query(
            url,
            i % 3 == 0,
            json!({"sql": "INSERT INTO kv_single (id, cnt, label) VALUES (?, ?, ?)", "params": [i, i * 10, format!("row-{i}")]}),
        )
        .await;
        assert_eq!(r.status(), 200, "strict fast Insert failed for id={i}");
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["rows_affected"], 1);
    }

    // Duplicate PK on single-shard FastWriteOp::Insert MUST still return 409 / 1062.
    let dup = query(
        u1.clone(),
        false,
        json!({"sql": "INSERT INTO kv_single (id, cnt, label) VALUES (?, ?, ?)", "params": [1, 999, "dup"]}),
    )
    .await;
    assert_eq!(dup.status(), 409);

    // 3. Concurrent hot-key FastWriteOp::AtomicUpdate (with same-wave hot-key folding!) across both nodes.
    let mut update_futs = Vec::new();
    for i in 0..16u64 {
        let url = if i % 2 == 0 { u1.clone() } else { u2.clone() };
        update_futs.push(tokio::spawn(query(
            url,
            i % 4 == 0,
            json!({"sql": "UPDATE kv_single SET cnt = cnt + 1 WHERE id = ?", "params": [1]}),
        )));
    }
    for fut in update_futs {
        let resp = fut.await.unwrap();
        assert_eq!(resp.status(), 200, "strict hot-key AtomicUpdate failed");
        let body: Value = resp.json().await.unwrap();
        assert_eq!(body["rows_affected"], 1);
    }
    let hot_row: Value = query(
        u2.clone(),
        false,
        json!({"sql": "SELECT cnt FROM kv_single WHERE id = 1"}),
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        hot_row["rows"],
        json!([[26]]),
        "initial 10 + 16 concurrent Strict AtomicUpdates must equal 26 with zero lost updates"
    );

    // 4. Single-shard FastWriteOp::InsertBatch (10 rows in one literal INSERT batch).
    let batch_vals = (101..=110)
        .map(|id| format!("({id}, {}, 'batch-{id}')", id * 2))
        .collect::<Vec<_>>()
        .join(", ");
    let batch_resp = query(
        u1.clone(),
        false,
        json!({"sql": format!("INSERT INTO kv_single (id, cnt, label) VALUES {batch_vals}")}),
    )
    .await;
    assert_eq!(batch_resp.status(), 200);
    assert_eq!(batch_resp.json::<Value>().await.unwrap()["rows_affected"], 10);

    // 5. Multi-shard batch INSERT on partitioned `kv_multi` MUST execute via Strict 2PC (never AsyncOneRtt).
    let multi_vals = (1..=12)
        .map(|id| format!("({id}, {})", id * 100))
        .collect::<Vec<_>>()
        .join(", ");
    let multi_resp = query(
        u2.clone(),
        false,
        json!({"sql": format!("INSERT INTO kv_multi (id, v) VALUES {multi_vals}")}),
    )
    .await;
    assert_eq!(multi_resp.status(), 200);
    assert_eq!(multi_resp.json::<Value>().await.unwrap()["rows_affected"], 12);

    // Verify Protocol::AsyncOneRtt is STILL strictly forbidden in Mode::Strict (BUG-C1).
    {
        let c1 = cl.running[&1].cluster.clone();
        let router = TxnRouter::new(c1.clone());
        let snap = c1.snapshot(0, None, false).await.unwrap();
        let tkey = |name: &[u8]| {
            let mut v = Vec::with_capacity(9 + name.len());
            v.push(simpledb_common::codec::NS_TENANT);
            v.extend_from_slice(&1u64.to_be_bytes());
            v.extend_from_slice(name);
            Bytes::from(v)
        };
        let writes: Changes = BTreeMap::from([
            (2, vec![WriteOp::Put { key: tkey(b"strict-no-1rtt-2"), value: Bytes::from_static(b"x") }]),
            (3, vec![WriteOp::Put { key: tkey(b"strict-no-1rtt-3"), value: Bytes::from_static(b"y") }]),
        ]);
        let mut plan = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
        assert_eq!(
            plan.protocol,
            Protocol::Two,
            "TxnRouter::plan must always pick Protocol::Two in Mode::Strict"
        );
        plan.protocol = Protocol::AsyncOneRtt;
        let forged = c1
            .transaction_step(
                2,
                Step::Start {
                    plan,
                    writes: writes[&2].clone(),
                    expected_lsn: 0,
                    min_commit: 0,
                },
            )
            .await;
        assert!(
            forged.is_err(),
            "BUG-C1: DataMachine in Mode::Strict MUST unconditionally reject Protocol::AsyncOneRtt"
        );
    }

    // 6. INV-EC-1: Cross-shard FastWriteOp in Mode::Strict must never commit behind an open snapshot.
    {
        let begin_r = http
            .post(format!("{u1}/v1/tx/begin"))
            .json(&json!({"isolation": "repeatable_read"}))
            .send()
            .await
            .unwrap();
        assert_eq!(begin_r.status(), 200);
        let tx_id = begin_r.json::<Value>().await.unwrap()["tx_id"]
            .as_str()
            .unwrap()
            .to_string();
        let wr = query(
            u2.clone(),
            true,
            json!({"sql": "INSERT INTO kv_single (id, cnt, label) VALUES (?, ?, ?)", "params": [500, 500, "after-begin"]}),
        )
        .await;
        assert_eq!(wr.status(), 200);
        let rr = http
            .post(format!("{u1}/v1/query"))
            .header("x-tx-id", &tx_id)
            .json(&json!({"sql": "SELECT id FROM kv_single WHERE id = 500"}))
            .send()
            .await
            .unwrap();
        assert_eq!(rr.status(), 200);
        assert_eq!(
            rr.json::<Value>().await.unwrap()["rows"],
            json!([]),
            "INV-EC-1 violated: open snapshot saw a later Mode::Strict FastWriteOp"
        );
        let _ = http
            .post(format!("{u1}/v1/tx/rollback"))
            .header("x-tx-id", &tx_id)
            .json(&json!({}))
            .send()
            .await;
    }

    // 7. Zero-Loss DR Protection Barrier Proof:
    //    Freeze S3 PUTs -> start a Mode::Strict FastWriteOp::Insert -> verify it MUST NOT ACK
    //    while S3 archiving is blocked -> unfreeze S3 -> verify it immediately completes & archives!
    cl.s3.freeze_puts.store(true, Ordering::Release);
    let frozen_write = tokio::spawn(query(
        u1.clone(),
        false,
        json!({"sql": "INSERT INTO kv_single (id, cnt, label) VALUES (?, ?, ?)", "params": [777, 777, "gated-by-s3"]}),
    ));
    let early = tokio::time::timeout(Duration::from_millis(400), async {
        // Wait while frozen; the write MUST remain pending waiting for S3 strict_prefix!
        sleep(Duration::from_millis(350)).await;
    })
    .await;
    assert!(early.is_ok());
    assert!(
        !frozen_write.is_finished(),
        "ZERO-LOSS VIOLATION: Mode::Strict FastWriteOp acknowledged BEFORE S3 archive proof was published!"
    );
    cl.s3.freeze_puts.store(false, Ordering::Release);
    let unblocked = timeout(Duration::from_secs(10), frozen_write)
        .await
        .expect("Strict write must complete promptly once S3 resumes")
        .unwrap();
    assert_eq!(unblocked.status(), 200);
    assert_eq!(unblocked.json::<Value>().await.unwrap()["rows_affected"], 1);

    // Verify S3 publication proof (`r.active`) already covers the Strict writes.
    let active = cl.running[&1].cluster.recovery().await.unwrap().active.unwrap();
    assert!(active.sequence >= 2, "expected S3 strict_prefix publications");

    // Capture live audit hashes across every data group's leader before destroying the cluster.
    let mut live_audits = BTreeMap::new();
    for g in cl.spec.groups().skip(1) {
        let leader = cl
            .running
            .values()
            .find(|n| {
                n.cluster
                    .net
                    .peer(g.id)
                    .is_some_and(|p| p.status().is_leader())
            })
            .unwrap();
        // Wait until Action::Protect has exposed the latest published index on the leader.
        let target_idx = active.through[&g.uuid];
        timeout(Duration::from_secs(10), async {
            loop {
                let m = leader.cluster.local_machine(g.id).unwrap();
                if m.cursor().protected_index >= target_idx {
                    break;
                }
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap();
        let m = leader.cluster.local_machine(g.id).unwrap();
        live_audits.insert(g.id, m.audit_view().await.unwrap());
    }

    // 8. Total Cluster Wipe + Full Offline DR Replay & `audit_archive` solely from S3!
    let (spec, obj_store, s3_handle) = cl.destroy_cluster_keep_s3().await;

    let plan = inspect_archive_with_store(&spec.dr.root, obj_store.clone())
        .await
        .unwrap();
    assert_eq!(plan.unresolved_prepares, 0);
    assert!(!plan.possible_unarchived_tail, "Mode::Strict has zero unarchived tail");
    // Out of 25 single-shard writes + 1 multi-shard 2PC batch, FastWriteOp executes without
    // creating legacy 1PC Transaction::Final records (proving the fast path actually ran!).
    assert!(
        plan.transactions < 20,
        "expected Mode::Strict single-shard writes to use FastWriteOp (got {} legacy tx records)",
        plan.transactions
    );

    let rebuilt = replay_archive_with_store(spec.clone(), obj_store)
        .await
        .unwrap();
    audit_archive(&rebuilt.groups, rebuilt.manifest.strict.as_ref())
        .expect("audit_archive must succeed on Mode::Strict FastWriteOp S3 archive");

    // Verify every single shard's replayed audit digest matches the pre-wipe live cluster 100%!
    for (gid, live_digest) in &live_audits {
        let replayed_digest = rebuilt.groups[gid].audit_view().await.unwrap();
        assert_eq!(
            &replayed_digest, live_digest,
            "S3 DR replay digest mismatch on shard {gid}"
        );
    }

    s3_handle.abort();
}
