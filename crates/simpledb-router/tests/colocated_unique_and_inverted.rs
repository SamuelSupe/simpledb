//! End-to-end 3-node multi-shard integration tests proving:
//! 1. Local `UNIQUE` BTree indexes (composite, reversed, DESC) and local JSON `Inverted` indexes
//!    on partitioned tables route and commit onto the EXACT owning row shard (0 cross-shard 2PC!).
//! 2. `CREATE UNIQUE INDEX` and `CREATE INDEX ... USING INVERTED` backfill entries route to the
//!    EXACT owning row shard via `commit_catalog` staged schema overlay.
//! 3. Exact UNIQUE point lookup, reversed/unpinned multi-shard UNIQUE scan, range scan, duplicate
//!    UNIQUE key detection across shards, JSON Inverted equality/range/`CoveringInvEq` fast read,
//!    and UPDATE/DELETE maintenance work 100% accurately across all shards.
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
    codec,
    config::{AuthConfig, ObjectStoreConfig, S3Config},
    native::{ClusterSpec, HEADER_CLUSTER, HEADER_GENERATION, Mode},
};
use simpledb_server::{
    ServerOptions,
    native::{self, DataRead, DataReply, Options},
};
use simpledb_storage::{ObjectStoreClient, engine::native::gate::Access};
use std::{
    collections::{BTreeMap, HashMap},
    net::{SocketAddr, TcpListener},
    sync::{
        Arc, RwLock,
        atomic::{AtomicU64, Ordering},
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

struct TestCluster {
    _dir: tempfile::TempDir,
    spec: Arc<ClusterSpec>,
    running: BTreeMap<u64, native::Running>,
    sql_handles: Vec<tokio::task::JoinHandle<simpledb_common::DbResult<()>>>,
    url: String,
    cid: String,
    generation: String,
    s3_handle: tokio::task::JoinHandle<()>,
}

impl TestCluster {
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
            .with_state(s3);
        let s3_listener = tokio::net::TcpListener::bind(s3_addr).await.unwrap();
        let s3_handle = tokio::spawn(async move {
            let _ = axum::serve(s3_listener, s3_router).await;
        });

        let mut spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        spec.nodes.truncate(3);
        spec.dr.mode = Mode::Balanced;
        spec.dr.interval_ms = 50;
        spec.dr.root = "s3://bucket/colocated-idx".into();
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
            prefix: "colocated-idx".into(),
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
                key: vec![73; 32],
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
        .expect("cluster baseline ready");

        let h = simpledb_router::native::http::start_with_options(
            &running[&1],
            Some(sql_addrs[&1]),
            None,
            AuthConfig::default(),
            ServerOptions::default(),
        )
        .await
        .unwrap();
        let url = format!("http://{}", sql_addrs[&1]);
        let cid = spec.identity.cluster_uuid.to_string();
        let generation = spec.identity.generation.to_string();
        let probe = reqwest::Client::new();
        timeout(Duration::from_secs(20), async {
            loop {
                if probe
                    .get(format!("{url}/v1/ready"))
                    .send()
                    .await
                    .is_ok_and(|r| r.status() == 200)
                {
                    break;
                }
                sleep(Duration::from_millis(60)).await;
            }
        })
        .await
        .expect("SQL endpoint ready");

        Self {
            _dir: dir,
            spec,
            running,
            sql_handles: vec![h],
            url,
            cid,
            generation,
            s3_handle,
        }
    }

    async fn shutdown(self) {
        for h in self.sql_handles {
            h.abort();
        }
        for (_, r) in self.running {
            r.shutdown().await;
        }
        self.s3_handle.abort();
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn partitioned_local_unique_btree_and_json_inverted_colocate_on_owning_row_shards() {
    let cl = TestCluster::start().await;
    let mut dh = reqwest::header::HeaderMap::new();
    dh.insert(HEADER_CLUSTER, cl.cid.parse().unwrap());
    dh.insert(HEADER_GENERATION, cl.generation.parse().unwrap());
    let http = reqwest::Client::builder()
        .default_headers(dh)
        .build()
        .unwrap();
    let url = cl.url.clone();

    let exec_raw = |body: Value| {
        let http = http.clone();
        let url = url.clone();
        async move {
            http.post(format!("{url}/v1/query"))
                .json(&body)
                .send()
                .await
                .unwrap()
        }
    };
    let exec_ok = |body: Value| async {
        let resp = exec_raw(body).await;
        let status = resp.status();
        let txt = resp.text().await.unwrap();
        assert_eq!(status, 200, "expected 200 OK, got {status}: {txt}");
        serde_json::from_str::<Value>(&txt).unwrap()
    };

    // 1. Create a 3-shard HASH-partitioned table with local UNIQUE BTree (composite + DESC)
    //    AND local JSON Inverted index.
    exec_ok(json!({
        "sql": "CREATE TABLE accounts ( \
            tenant_id BIGINT NOT NULL, \
            id BIGINT NOT NULL, \
            email VARCHAR(128), \
            note VARCHAR(64) NOT NULL DEFAULT 'ok', \
            updated_at TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP(3) ON UPDATE CURRENT_TIMESTAMP(3), \
            doc JSON, \
            PRIMARY KEY (tenant_id, id), \
            UNIQUE KEY uk_tenant_email (tenant_id, email), \
            UNIQUE KEY uk_email_tenant_desc (email DESC, tenant_id DESC), \
            KEY idx_doc_inv (doc) USING INVERTED \
        ) PARTITION BY HASH (tenant_id) PARTITIONS 3"
    }))
    .await;

    // Insert 12 rows spanning all 3 shards (plus NULL email rows and shared-email across tenants).
    let rows = [
        (1i64, 101i64, Some("alice@acme.io"), r#"{"city":"Tokyo","score":90,"tier":"pro"}"#),
        (2, 102, Some("bob@beta.io"), r#"{"city":"Osaka","score":40,"tier":"free"}"#),
        (3, 103, Some("carol@gamma.io"), r#"{"city":"Tokyo","score":75,"tier":"pro"}"#),
        (4, 104, Some("shared@x.io"), r#"{"city":"Berlin","score":60,"tier":"pro"}"#),
        (5, 105, Some("shared@x.io"), r#"{"city":"Tokyo","score":55,"tier":"free"}"#),
        (6, 106, Some("shared@x.io"), r#"{"city":"London","score":85,"tier":"pro"}"#),
        (7, 107, None, r#"{"city":"Paris","score":30,"tier":"free"}"#),
        (7, 108, None, r#"{"city":"Tokyo","score":95,"tier":"pro"}"#),
        (8, 109, Some("dave@delta.io"), r#"{"city":"Osaka","score":65,"tier":"pro"}"#),
        (9, 110, Some("erin@eps.io"), r#"{"city":"Tokyo","score":20,"tier":"free"}"#),
        (10, 111, Some("frank@zeta.io"), r#"{"city":"Berlin","score":80,"tier":"pro"}"#),
        (11, 112, Some("grace@eta.io"), r#"{"city":"Tokyo","score":50,"tier":"pro"}"#),
    ];

    // Pre-insert row 1 to warm PathDict (`$.city`, `$.score`, `$.tier`), then verify
    // EVERY subsequent single-row INSERT commits on EXACTLY 1 shard (0 cross-shard 2PC!).
    exec_ok(json!({
        "sql": "INSERT INTO accounts (tenant_id, id, email, doc) VALUES (?, ?, ?, ?)",
        "params": [rows[0].0, rows[0].1, rows[0].2, rows[0].3]
    }))
    .await;

    let read_shard_business = |cluster: Arc<native::Cluster>, gids: Vec<u64>| async move {
        let mut out = BTreeMap::new();
        for gid in gids {
            let DataReply::Progress(_, f) = cluster
                .read_group(gid, DataRead::Progress)
                .await
                .unwrap()
            else {
                panic!("expected DataReply::Progress");
            };
            out.insert(gid, f.last_business);
        }
        out
    };
    let data_gids: Vec<u64> = cl.spec.groups().skip(1).map(|g| g.id).collect();
    let cluster1 = cl.running[&1].cluster.clone();

    for &(tid_v, id_v, email_v, doc_v) in &rows[1..] {
        let before = read_shard_business(cluster1.clone(), data_gids.clone()).await;
        let email_json = match email_v {
            Some(s) => Value::String(s.into()),
            None => Value::Null,
        };
        exec_ok(json!({
            "sql": "INSERT INTO accounts (tenant_id, id, email, doc) VALUES (?, ?, ?, ?)",
            "params": [tid_v, id_v, email_json, doc_v]
        }))
        .await;
        let after = read_shard_business(cluster1.clone(), data_gids.clone()).await;
        let touched: Vec<u64> = data_gids
            .iter()
            .copied()
            .filter(|gid| after[gid] > before[gid])
            .collect();
        assert_eq!(
            touched.len(),
            1,
            "single-row INSERT (tenant_id={tid_v}, id={id_v}) with 2 local UNIQUE + 1 local Inverted \
             index MUST commit on exactly 1 shard (0 cross-shard 2PC), but touched shards {touched:?}"
        );
    }

    // 2. Verify PHYSICAL CO-LOCATION across all 3 data shards directly via per-shard DataRead::Page:
    //    Every DATA_TAG_INDEX (UNIQUE) and DATA_TAG_INVERTED key for `accounts` MUST live on
    //    the EXACT SAME shard group as its owning DATA_TAG_ROW key!
    let mut row_shards: HashMap<Vec<u8>, u64> = HashMap::new();
    let mut unique_shards: Vec<(u64, Vec<u8>, Vec<u8>)> = Vec::new();
    let mut inv_shards: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut accounts_table_id: Option<u32> = None;

    let snap = cluster1.snapshot(0, None, false).await.unwrap();
    for &gid in &data_gids {
        let (_, progress, _) = cluster1
            .read_barrier_for(gid, &snap, vec![], None)
            .await
            .unwrap();
        let access = Access {
            instance: snap.instance,
            ts: snap.ts,
            proof: snap.ticket.guard,
            tables: vec![],
            schema: snap.ticket.schema,
            epoch: progress.epoch,
        };
        let DataReply::Page(entries, has_more) = cluster1
            .read_group(
                gid,
                DataRead::Page {
                    access,
                    start: codec::tenant_key_prefix(1),
                    end: codec::tenant_key_end(1),
                    rows: 4096,
                    bytes: 4 << 20,
                    reverse: false,
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected DataReply::Page");
        };
        assert!(!has_more);
        for (k, v) in entries {
            if let Some((_, tbl_id, _)) = codec::extract_data_table_and_write_ts(&k) {
                match k[14] {
                    codec::DATA_TAG_ROW => {
                        accounts_table_id.get_or_insert(tbl_id);
                        if Some(tbl_id) == accounts_table_id {
                            row_shards.insert(k[15..].to_vec(), gid);
                        }
                    }
                    codec::DATA_TAG_INDEX if Some(tbl_id) == accounts_table_id => {
                        unique_shards.push((gid, k.to_vec(), v.to_vec()));
                    }
                    codec::DATA_TAG_INVERTED if Some(tbl_id) == accounts_table_id => {
                        inv_shards.push((gid, k.to_vec()));
                    }
                    _ => {}
                }
            }
        }
    }

    assert_eq!(row_shards.len(), 12, "all 12 rows must be present across shards");
    let used_shards: std::collections::BTreeSet<u64> = row_shards.values().copied().collect();
    assert_eq!(used_shards.len(), 3, "test dataset must span all 3 partition shards");
    assert_eq!(
        unique_shards.len(),
        20, // 10 non-NULL email rows * 2 UNIQUE indexes
        "expected 20 local UNIQUE BTree entries across all shards"
    );
    for (shard_gid, _uk, pk_val) in &unique_shards {
        assert_eq!(
            row_shards.get(pk_val),
            Some(shard_gid),
            "LOCAL UNIQUE BTree entry on shard {shard_gid} does NOT match owning row shard {:?}",
            row_shards.get(pk_val)
        );
    }
    assert!(
        inv_shards.len() >= 36, // 12 rows * 3 leaf paths (city, score, tier)
        "expected >= 36 local JSON Inverted entries across all shards, got {}",
        inv_shards.len()
    );
    for (shard_gid, ik) in &inv_shards {
        let pk = codec::extract_pk_from_inverted_index_key(ik).unwrap();
        assert_eq!(
            row_shards.get(pk),
            Some(shard_gid),
            "LOCAL JSON Inverted posting on shard {shard_gid} does NOT match owning row shard {:?}",
            row_shards.get(pk)
        );
    }

    // 3. Verify EXACT UNIQUE point lookup, reversed DESC lookup, unpinned multi-shard scan,
    //    duplicate UNIQUE key detection across shards, and JSON Inverted + CoveringInvEq queries!
    let p1 = exec_ok(json!({
        "sql": "SELECT tenant_id, id, email FROM accounts WHERE tenant_id = ? AND email = ?",
        "params": [3, "carol@gamma.io"]
    }))
    .await;
    assert_eq!(p1["rows"], json!([[3, 103, "carol@gamma.io"]]));

    // Unpinned scan on `uk_email_tenant_desc` (`WHERE email = 'shared@x.io'` spans multiple shards!)
    let shared = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM accounts WHERE email = 'shared@x.io' ORDER BY tenant_id ASC"
    }))
    .await;
    assert_eq!(shared["rows"], json!([[4, 104], [5, 105], [6, 106]]));

    // Duplicate UNIQUE key detection on owning shard rejects with 409!
    let dup = exec_raw(json!({
        "sql": "INSERT INTO accounts (tenant_id, id, email, doc) VALUES (?, ?, ?, ?)",
        "params": [3, 999, "carol@gamma.io", r#"{"city":"Rome","score":1}"#]
    }))
    .await;
    assert_eq!(dup.status(), 409, "duplicate (tenant_id, email) must return 409 DuplicateKey");

    // JSON Inverted exact equality across all 3 shards
    let tokyo = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM accounts WHERE doc->>'$.city' = 'Tokyo' ORDER BY tenant_id, id"
    }))
    .await;
    assert_eq!(
        tokyo["rows"],
        json!([[1, 101], [3, 103], [5, 105], [7, 108], [9, 110], [11, 112]])
    );

    // `CoveringInvEq` fast read (run twice so template cache is warm!)
    for _ in 0..2 {
        let cov = exec_ok(json!({
            "sql": "SELECT tenant_id, id FROM accounts WHERE doc->>'$.city' = ?",
            "params": ["Tokyo"]
        }))
        .await;
        let mut got: Vec<(i64, i64)> = cov["rows"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| (r[0].as_i64().unwrap(), r[1].as_i64().unwrap()))
            .collect();
        got.sort();
        assert_eq!(got, vec![(1, 101), (3, 103), (5, 105), (7, 108), (9, 110), (11, 112)]);
    }

    // JSON Inverted numeric range scan across all 3 shards
    let hi_score = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM accounts WHERE CAST(doc->>'$.score' AS SIGNED) >= 80 ORDER BY tenant_id, id"
    }))
    .await;
    assert_eq!(
        hi_score["rows"],
        json!([[1, 101], [6, 106], [7, 108], [10, 111]])
    );

    // 4. Post-populate `CREATE UNIQUE INDEX` + `CREATE INDEX ... USING INVERTED` backfill co-location!
    exec_ok(json!({
        "sql": "CREATE TABLE backfill_tbl ( \
            tenant_id BIGINT NOT NULL, \
            id BIGINT NOT NULL, \
            code VARCHAR(32) NOT NULL, \
            meta JSON, \
            PRIMARY KEY (tenant_id, id) \
        ) PARTITION BY HASH (tenant_id) PARTITIONS 3"
    }))
    .await;
    for i in 1..=9i64 {
        exec_ok(json!({
            "sql": "INSERT INTO backfill_tbl VALUES (?, ?, ?, ?)",
            "params": [i, i * 10, format!("C-{i}"), format!(r#"{{"tag":"{}"}}"#, if i % 2 == 0 { "even" } else { "odd" })]
        }))
        .await;
    }
    exec_ok(json!({
        "sql": "CREATE UNIQUE INDEX uq_bf_code ON backfill_tbl (tenant_id, code)"
    }))
    .await;
    exec_ok(json!({
        "sql": "CREATE INDEX inv_bf_meta ON backfill_tbl (meta) USING INVERTED"
    }))
    .await;
    // Both backfilled indexes MUST find all rows across all 3 shards!
    let bf_uq = exec_ok(json!({
        "sql": "SELECT id FROM backfill_tbl WHERE tenant_id = 5 AND code = 'C-5'"
    }))
    .await;
    assert_eq!(bf_uq["rows"], json!([[50]]));
    let bf_inv = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM backfill_tbl WHERE meta->>'$.tag' = 'even' ORDER BY tenant_id"
    }))
    .await;
    assert_eq!(bf_inv["rows"], json!([[2, 20], [4, 40], [6, 60], [8, 80]]));
    // Duplicate against a backfilled UNIQUE entry MUST be caught!
    let bf_dup = exec_raw(json!({
        "sql": "INSERT INTO backfill_tbl VALUES (5, 999, 'C-5', '{\"tag\":\"x\"}')"
    }))
    .await;
    assert_eq!(bf_dup.status(), 409);

    // 5. UPDATE & DELETE maintain co-located UNIQUE and Inverted indexes in 1 shard (0 2PC)!
    let before_upd = read_shard_business(cluster1.clone(), data_gids.clone()).await;
    exec_ok(json!({
        "sql": "UPDATE accounts SET doc = '{\"city\":\"Kyoto\",\"score\":99,\"tier\":\"pro\"}' WHERE tenant_id = 1 AND id = 101"
    }))
    .await;
    let after_upd = read_shard_business(cluster1.clone(), data_gids.clone()).await;
    let upd_touched: Vec<u64> = data_gids
        .iter()
        .copied()
        .filter(|gid| after_upd[gid] > before_upd[gid])
        .collect();
    assert_eq!(
        upd_touched.len(),
        1,
        "single-row UPDATE touching local Inverted index MUST commit on 1 shard, touched {upd_touched:?}"
    );
    let tokyo_after_upd = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM accounts WHERE doc->>'$.city' = 'Tokyo' ORDER BY tenant_id, id"
    }))
    .await;
    assert_eq!(
        tokyo_after_upd["rows"],
        json!([[3, 103], [5, 105], [7, 108], [9, 110], [11, 112]])
    );
    let kyoto = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM accounts WHERE doc->>'$.city' = 'Kyoto'"
    }))
    .await;
    assert_eq!(kyoto["rows"], json!([[1, 101]]));

    let before_del = read_shard_business(cluster1.clone(), data_gids.clone()).await;
    exec_ok(json!({
        "sql": "DELETE FROM accounts WHERE tenant_id = 3 AND id = 103"
    }))
    .await;
    let after_del = read_shard_business(cluster1.clone(), data_gids.clone()).await;
    let del_touched: Vec<u64> = data_gids
        .iter()
        .copied()
        .filter(|gid| after_del[gid] > before_del[gid])
        .collect();
    assert_eq!(
        del_touched.len(),
        1,
        "single-row DELETE touching 2 local UNIQUE + 1 local Inverted index MUST commit on 1 shard, touched {del_touched:?}"
    );
    // Deleted UNIQUE email can now be re-inserted cleanly, and deleted JSON posting is gone!
    exec_ok(json!({
        "sql": "INSERT INTO accounts (tenant_id, id, email, doc) VALUES (3, 303, 'carol@gamma.io', '{\"city\":\"Sapporo\",\"score\":12}')"
    }))
    .await;
    let carol_new = exec_ok(json!({
        "sql": "SELECT id FROM accounts WHERE tenant_id = 3 AND email = 'carol@gamma.io'"
    }))
    .await;
    assert_eq!(carol_new["rows"], json!([[303]]));

    // 6. Partitioned CTAS (brand-new partitioned table with local UNIQUE + local JSON Inverted
    //    indexes populated in the same DDL commit): all rows & index entries MUST route to their
    //    exact owning partition shards (NOT default_group)!
    exec_ok(json!({
        "sql": "CREATE TABLE ctas_accounts ( \
            tenant_id BIGINT NOT NULL, \
            id BIGINT NOT NULL, \
            email VARCHAR(64), \
            doc JSON, \
            PRIMARY KEY (tenant_id, id), \
            UNIQUE KEY uq_ctas_email (tenant_id, email), \
            KEY inv_ctas_doc (doc) USING INVERTED \
        ) AS SELECT tenant_id, id, email, doc FROM accounts \
        PARTITION BY HASH (tenant_id) PARTITIONS 3"
    }))
    .await;
    let ctas_cnt = exec_ok(json!({
        "sql": "SELECT COUNT(*) FROM ctas_accounts"
    }))
    .await;
    assert_eq!(ctas_cnt["rows"], json!([[12]]));
    let ctas_uq = exec_ok(json!({
        "sql": "SELECT id FROM ctas_accounts WHERE tenant_id = 5 AND email = 'shared@x.io'"
    }))
    .await;
    assert_eq!(ctas_uq["rows"], json!([[105]]));
    let ctas_inv = exec_ok(json!({
        "sql": "SELECT tenant_id, id FROM ctas_accounts WHERE doc->>'$.city' = 'Kyoto'"
    }))
    .await;
    assert_eq!(ctas_inv["rows"], json!([[1, 101]]));
    let ctas_dup = exec_raw(json!({
        "sql": "INSERT INTO ctas_accounts (tenant_id, id, email, doc) VALUES (5, 999, 'shared@x.io', '{}')"
    }))
    .await;
    assert_eq!(ctas_dup.status(), 409, "duplicate on CTAS-populated local UNIQUE index must return 409");

    // Inspect raw shard storage to prove CTAS rows, UNIQUE entries, and Inverted postings span
    // all 3 partition shards and every index entry is co-located with its owning row shard.
    let mut ctas_row_shards: std::collections::BTreeMap<Vec<u8>, u64> = Default::default();
    let mut ctas_uq_shards: Vec<(u64, Vec<u8>)> = Vec::new();
    let mut ctas_inv_shards: Vec<(u64, Vec<u8>)> = Vec::new();
    let accounts_tid = accounts_table_id.unwrap();
    // Identify ctas_accounts table_id (largest table_id > accounts_tid + backfill_tbl)
    let ctas_snap = cluster1.snapshot(0, None, false).await.unwrap();
    let mut max_tid = 0u32;
    let mut shard_entries: Vec<(u64, Vec<(Bytes, Bytes)>)> = Vec::new();
    for &gid in &data_gids {
        let (_, progress, _) = cluster1
            .read_barrier_for(gid, &ctas_snap, vec![], None)
            .await
            .unwrap();
        let access = Access {
            instance: ctas_snap.instance,
            ts: ctas_snap.ts,
            proof: ctas_snap.ticket.guard,
            tables: vec![],
            schema: ctas_snap.ticket.schema,
            epoch: progress.epoch,
        };
        let DataReply::Page(entries, has_more) = cluster1
            .read_group(
                gid,
                DataRead::Page {
                    access,
                    start: codec::tenant_key_prefix(1),
                    end: codec::tenant_key_end(1),
                    rows: 4096,
                    bytes: 4 << 20,
                    reverse: false,
                },
            )
            .await
            .unwrap()
        else {
            panic!("expected DataReply::Page");
        };
        assert!(!has_more);
        for (k, _) in &entries {
            if let Some((_, tbl_id, _)) = codec::extract_data_table_and_write_ts(k)
                && k[14] == codec::DATA_TAG_ROW
                && tbl_id > accounts_tid
            {
                max_tid = max_tid.max(tbl_id);
            }
        }
        shard_entries.push((gid, entries));
    }
    assert!(max_tid > accounts_tid, "ctas_accounts table_id must be present");
    let ctas_table_id = max_tid;
    for (gid, entries) in shard_entries {
        for (k, v) in entries {
            if let Some((_, tbl_id, _)) = codec::extract_data_table_and_write_ts(&k)
                && tbl_id == ctas_table_id
            {
                match k[14] {
                    codec::DATA_TAG_ROW => {
                        ctas_row_shards.insert(k[15..].to_vec(), gid);
                    }
                    codec::DATA_TAG_INDEX => {
                        ctas_uq_shards.push((gid, v.to_vec()));
                    }
                    codec::DATA_TAG_INVERTED => {
                        ctas_inv_shards.push((gid, k.to_vec()));
                    }
                    _ => {}
                }
            }
        }
    }
    assert_eq!(ctas_row_shards.len(), 12, "all 12 CTAS rows must exist across partition shards");
    let ctas_used_shards: std::collections::BTreeSet<u64> = ctas_row_shards.values().copied().collect();
    assert_eq!(ctas_used_shards.len(), 3, "CTAS rows must span all 3 partition shards");
    assert_eq!(ctas_uq_shards.len(), 10, "expected 10 non-NULL CTAS local UNIQUE index entries");
    for (shard_gid, pk_val) in &ctas_uq_shards {
        let row_gid = ctas_row_shards
            .get(pk_val)
            .expect("CTAS UNIQUE index entry PK must match a CTAS row");
        assert_eq!(shard_gid, row_gid, "CTAS local UNIQUE key must be co-located with owning row");
    }
    assert!(!ctas_inv_shards.is_empty());
    for (shard_gid, ik) in &ctas_inv_shards {
        let pk = codec::extract_pk_from_inverted_index_key(ik).unwrap();
        let row_gid = ctas_row_shards
            .get(pk)
            .expect("CTAS Inverted index key PK must match a CTAS row");
        assert_eq!(shard_gid, row_gid, "CTAS local Inverted key must be co-located with owning row");
    }

    cl.shutdown().await;
}
