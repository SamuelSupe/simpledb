use super::*;

#[tokio::test]
async fn limit_and_unsupported_write_forms_fail_before_staging() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE t(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("INSERT INTO t VALUES (1,1),(2,2),(3,3)").await;
    for sql in [
        "UPDATE t SET v=0 WHERE v>0 ORDER BY id LIMIT 1",
        "DELETE FROM t LIMIT 1",
        "REPLACE INTO t VALUES (1,4)",
        "INSERT INTO t VALUES(1,3) ON DUPLICATE KEY UPDATE v=3",
    ] {
        assert_eq!(c.query_raw(sql).await.0, 400, "{sql}");
    }
    let b = json!({"sql":"UPDATE t SET v=? WHERE id=? LIMIT 0","params":[0,1]});
    for _ in 0..2 {
        assert_eq!(post(&c.url(), "/v1/query", b.clone()).await.0, 400);
    }
    assert_eq!(
        c.tx_batch(json!([{"sql":"DELETE FROM t WHERE id=2"},{"sql":"DELETE FROM t LIMIT 1"}]))
            .await
            .0,
        400
    );
    assert_eq!(
        c.query("SELECT * FROM t ORDER BY id").await["rows"],
        json!([[1, 1], [2, 2], [3, 3]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn logical_key_order_survives_partition_grouping() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE m(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6")
        .await;
    let insert = "INSERT INTO m VALUES(0,10),(1,10),(2,10),(3,10),(4,10),(5,10)";
    let update = "UPDATE m SET v=20 WHERE v=10";
    let t = begin(&c).await;
    for sql in [insert, update] {
        assert_eq!(tx(&c, &t, sql).await.1["rows_affected"], 6);
    }
    assert_eq!(
        tx(&c, &t, "SELECT SUM(v) FROM m").await.1["rows"],
        json!([[120]])
    );
    assert_eq!(finish(&c, &t, "commit").await, 200);
    assert_eq!(
        c.query("SELECT SUM(v) FROM m").await["rows"],
        json!([[120]])
    );
    let t = begin(&c).await;
    for sql in ["UPDATE m SET v=50 WHERE id=4", "DELETE FROM m WHERE v=50"] {
        assert_eq!(tx(&c, &t, sql).await.1["rows_affected"], 1);
    }
    assert_eq!(finish(&c, &t, "commit").await, 200);
    assert_eq!(
        c.query("SELECT * FROM m WHERE id=4").await["rows"],
        json!([])
    );
    for keyed in [false, true] {
        c.query("DELETE FROM m").await;
        let mut r = c
            .client
            .post(format!("{}/v1/tx/batch", c.url()))
            .json(&json!({"statements":[{"sql":insert},{"sql":update}]}));
        if keyed {
            r = r.header("Idempotency-Key", "logical-key-order");
        }
        let r = r.send().await.unwrap();
        assert_eq!(r.status(), 200, "{}", r.text().await.unwrap());
        assert_eq!(
            c.query("SELECT SUM(v) FROM m").await["rows"],
            json!([[120]])
        );
    }
    c.shutdown().await;
}

#[tokio::test]
async fn ignore_uses_input_order_across_cells() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query(
        "CREATE TABLE g(id BIGINT PRIMARY KEY,v VARCHAR(20)) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("CREATE GLOBAL UNIQUE INDEX gv ON g(v)").await;
    c.query("INSERT IGNORE INTO g VALUES (2,'same'),(1,'same'),(0,'same')")
        .await;
    assert_eq!(c.query("SELECT id FROM g").await["rows"], json!([[2]]));
    c.shutdown().await;
}

#[tokio::test]
async fn split_preserves_sibling_rows_and_unique_keys() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE ev (id BIGINT NOT NULL,area BIGINT NOT NULL,v BIGINT,PRIMARY KEY(id,area),UNIQUE KEY uq(area,v)) PARTITION BY RANGE(area) (PARTITION p0 VALUES LESS THAN (100),PARTITION p1 VALUES LESS THAN (200),PARTITION p2 VALUES LESS THAN MAXVALUE)").await;
    let ts = c
        .query("INSERT INTO ev VALUES (1,20,11),(2,120,22),(3,170,33),(4,260,44)")
        .await["lsn"]
        .clone();
    c.query("ALTER TABLE ev SPLIT PARTITION p1 AT (150) INTO (PARTITION pa, PARTITION pb ON CELL 'cell-1')").await;
    assert_eq!(
        c.query("SELECT * FROM ev ORDER BY id").await["rows"],
        json!([[1, 20, 11], [2, 120, 22], [3, 170, 33], [4, 260, 44]])
    );
    assert_eq!(c.query_raw("INSERT INTO ev VALUES(5,170,33)").await.0, 409);
    assert_eq!(
        post(
            &c.url(),
            "/v1/query",
            json!({"sql":"SELECT COUNT(*) FROM ev","as_of_lsn":ts})
        )
        .await
        .0,
        409
    );
    c.shutdown().await;
}

#[tokio::test]
async fn split_balance_and_backfill_stream_large_sibling_partitions() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE wide(id BIGINT PRIMARY KEY,tag BIGINT,payload VARCHAR(8192)) PARTITION BY RANGE(id) (PARTITION small VALUES LESS THAN (100),PARTITION mid VALUES LESS THAN (10000),PARTITION tail VALUES LESS THAN MAXVALUE)").await;
    c.query("INSERT INTO wide VALUES(1,1,'a'),(51,51,'b'),(52,52,'c')")
        .await;
    // Two sibling partitions together exceed the 64 MiB result budget, while
    // the partition being split contains only three rows.
    let payload = "x".repeat(8_000);
    for first in [1_000, 10_000] {
        for start in (first..first + 4_352).step_by(128) {
            let tuples = (start..start + 128)
                .map(|id| format!("({id},{id},?)"))
                .collect::<Vec<_>>()
                .join(",");
            c.query_params(
                &format!("INSERT INTO wide VALUES {tuples}"),
                json!(vec![&payload; 128]),
            )
            .await;
        }
    }
    c.query("UPDATE wide SET tag=77777 WHERE id=1260").await;
    c.query("DELETE FROM wide WHERE id=1261").await;
    c.query("ALTER TABLE wide SPLIT PARTITION small AT (50) INTO (PARTITION lo, PARTITION hi ON CELL 'cell-2')").await;
    for dry in [true, false] {
        let (status, body) = post(
            &c.url(),
            "/v1/router/distributed/rebalance",
            json!({"tenant":"default","dry_run":dry}),
        )
        .await;
        assert_eq!(status, 200, "{body}");
        assert_eq!(body["moves"][0]["partition"], "hi", "{body}");
        assert_eq!(body["moves"][0]["to"], "cell-1", "{body}");
        assert_eq!(
            c.query("SELECT COUNT(*) FROM wide").await["rows"],
            json!([[8706]])
        );
    }
    c.query("CREATE GLOBAL UNIQUE INDEX by_tag ON wide(tag)")
        .await;
    for (tag, expected) in [
        (51, json!([[51]])),
        (77777, json!([[1260]])),
        (1260, json!([])),
        (1261, json!([])),
        (14351, json!([[14351]])),
    ] {
        assert_eq!(
            c.query(&format!("SELECT id FROM wide WHERE tag={tag}"))
                .await["rows"],
            expected
        );
    }
    assert_eq!(
        c.query("SELECT payload FROM wide WHERE id=14351").await["rows"],
        json!([[payload]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn split_rebuilds_unique_in_moved_range() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE eu(area BIGINT NOT NULL,id BIGINT NOT NULL,v BIGINT,PRIMARY KEY(area,id), UNIQUE KEY uq(area,v)) PARTITION BY RANGE(area) (PARTITION p0 VALUES LESS THAN (100), PARTITION p1 VALUES LESS THAN MAXVALUE)").await;
    c.query("INSERT INTO eu VALUES (10,1,77),(70,2,88),(150,3,99)")
        .await;
    c.query("ALTER TABLE eu SPLIT PARTITION p0 AT (50) INTO (PARTITION pa, PARTITION pb ON CELL 'cell-3')").await;
    assert_eq!(c.query_raw("INSERT INTO eu VALUES(70,4,88)").await.0, 409);
    c.shutdown().await;
}

#[tokio::test]
async fn database_and_mixed_snapshots_do_not_fall_through() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE DATABASE temp1").await;
    c.query(
        "CREATE TABLE temp1.tt(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("CREATE TABLE names(id BIGINT PRIMARY KEY,n VARCHAR(16))")
        .await;
    c.query("INSERT INTO names VALUES(1,'old')").await;
    let ts = c
        .query("INSERT INTO temp1.tt VALUES(0,11),(1,22),(2,33)")
        .await["lsn"]
        .clone();
    let q = "SELECT a.id,a.v,b.n FROM temp1.tt a JOIN names b ON a.id=b.id";
    assert_eq!(
        post(&c.url(), "/v1/query", json!({"sql":q,"as_of_lsn":ts}))
            .await
            .0,
        400
    );
    for sql in ["DROP DATABASE temp1", "DROP SCHEMA temp1"] {
        assert_eq!(c.query_raw(sql).await.0, 400, "{sql}");
    }
    assert_eq!(
        c.query("SELECT COUNT(*) FROM temp1.tt").await["rows"],
        json!([[3]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn distributed_keys_and_operators_use_column_collations() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE pkp (v VARCHAR(20) COLLATE utf8mb4_unicode_ci PRIMARY KEY,n BIGINT) PARTITION BY KEY(v) PARTITIONS 3").await;
    c.query("INSERT INTO pkp VALUES ('a',1)").await;
    assert_eq!(
        c.query("SELECT * FROM pkp WHERE v='A'").await["rows"],
        json!([["a", 1]])
    );
    assert_eq!(c.query_raw("INSERT INTO pkp VALUES ('A',2)").await.0, 409);
    c.query_params("UPDATE pkp SET n=? WHERE v=?", json!([9, "A"]))
        .await;
    assert_eq!(
        c.query_params("SELECT n FROM pkp WHERE v=?", json!(["a"]))
            .await["rows"],
        json!([[9]])
    );
    c.query("CREATE TABLE textp (id BIGINT PRIMARY KEY,v VARCHAR(64) COLLATE utf8mb4_unicode_ci) PARTITION BY HASH(id) PARTITIONS 3").await;
    c.query("INSERT INTO textp VALUES (1,'a'),(2,'A'),(3,'B')")
        .await;
    assert_eq!(
        c.query("SELECT DISTINCT v FROM textp").await["rows"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    assert_eq!(
        c.query("SELECT COUNT(DISTINCT v) FROM textp").await["rows"],
        json!([[2]])
    );
    assert_eq!(
        c.query("SELECT COUNT(*) AS n FROM textp GROUP BY v ORDER BY n")
            .await["rows"],
        json!([[1], [2]])
    );
    assert_eq!(
        c.query("SELECT id FROM textp ORDER BY v,id LIMIT 2").await["rows"],
        json!([[1], [2]])
    );
    assert_eq!(
        c.query("SELECT a.id FROM textp a JOIN pkp b ON a.v=b.v ORDER BY a.id")
            .await["rows"],
        json!([[1], [2]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn local_and_read_committed_sessions_choose_the_right_snapshot() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE ordinary(id BIGINT PRIMARY KEY,v BIGINT)")
        .await;
    c.query("CREATE TABLE pp(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("INSERT INTO pp VALUES(1,10)").await;
    let t = begin(&c).await;
    assert_eq!(tx(&c, &t, "INSERT INTO ordinary VALUES(1,1)").await.0, 200);
    assert_ne!(tx(&c, &t, "DELETE FROM pp").await.0, 200);
    assert_eq!(finish(&c, &t, "rollback").await, 200);
    assert_eq!(c.query("SELECT * FROM ordinary").await["rows"], json!([]));
    let (_, b) = post(
        &c.url(),
        "/v1/tx/begin",
        json!({"isolation":"read_committed"}),
    )
    .await;
    let id = &b["tx_id"];
    let q = "SELECT v FROM pp WHERE id=1";
    assert_eq!(tx(&c, id, q).await.1["rows"], json!([[10]]));
    c.query("UPDATE pp SET v=20 WHERE id=1").await;
    assert_eq!(tx(&c, id, q).await.1["rows"], json!([[20]]));
    assert_eq!(finish(&c, id, "commit").await, 200);
    c.query("DROP TABLE pp").await;
    let t = begin(&c).await;
    assert_eq!(tx(&c, &t, "INSERT INTO ordinary VALUES(1,1)").await.0, 200);
    assert_eq!(finish(&c, &t, "commit").await, 200);
    assert_eq!(
        c.query("SELECT * FROM ordinary").await["rows"],
        json!([[1, 1]])
    );
    c.shutdown().await;
}
#[tokio::test]
async fn published_replica_snapshots_fence_fast_commits() {
    let c = ThreeCellCluster::start(true, true).await;
    let b = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        c.primaries[0].url(),
        vec![c.replicas[0].url()],
        RouterOptions {
            default_cell_id: Some("cell-1".into()),
            distributed: Some(DistributedConfig {
                enabled: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for i in 1..=2 {
        b.state.directory.upsert_cell(
            format!("cell-{}", i + 1),
            c.primaries[i].url(),
            vec![c.replicas[i].url()],
        );
    }
    c.query("CREATE TABLE bal(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("INSERT INTO bal VALUES(0,1),(1,10),(2,100)").await;
    let dist = b.state.dist.as_ref().unwrap().clone();
    for k in 1..=2 {
        let t = begin(&c).await;
        assert_eq!(tx(&c, &t, "UPDATE bal SET v=v+1 WHERE id=1").await.0, 200);
        if k == 2 {
            assert_eq!(tx(&c, &t, "UPDATE bal SET v=v+1 WHERE id=2").await.0, 200);
        }
        let mark = c
            .client
            .post(format!("{}/v1/query", b.url()))
            .json(&json!({"sql":"SELECT v FROM bal WHERE id=0"}))
            .send()
            .await
            .unwrap();
        let ts = mark.headers()["x-db-global-ts"]
            .to_str()
            .unwrap()
            .parse::<u64>()
            .unwrap();
        tokio::time::timeout(Duration::from_secs(5), async {
            while !dist.pick_read_url("cell-2", ts, false).unwrap().1 {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .unwrap();
        let snap = json!({"sql":"SELECT v FROM bal WHERE id=1","as_of_lsn":ts});
        let read = |pref: &'static str| {
            c.client
                .post(format!("{}/v1/query", b.url()))
                .header("X-DB-Read-Preference", pref)
                .json(&snap)
                .send()
        };
        let before: Value = read("replica").await.unwrap().json().await.unwrap();
        assert_eq!(before["rows"], json!([[9 + k]]));
        let (code, done) = post(&c.url(), "/v1/tx/commit", json!({"tx_id":t})).await;
        assert_eq!(code, 200, "{done}");
        assert!(done["commit_lsn"].as_u64().unwrap() > ts, "{done} vs {ts}");
        for pref in ["primary", "replica"] {
            let r: Value = read(pref).await.unwrap().json().await.unwrap();
            assert_eq!(r["rows"], before["rows"]);
        }
    }
    b.shutdown().await;
    c.shutdown().await;
}

#[tokio::test]
async fn expired_orphan_is_fenced_before_secondary_cleanup() {
    let c = ThreeCellCluster::start(false, false).await;
    let d = c.router.state.dist.as_ref().unwrap().clone();
    for t in ["acct", "other"] {
        c.query(&format!("CREATE TABLE {t} (id BIGINT PRIMARY KEY, bal BIGINT) PARTITION BY HASH(id) PARTITIONS 3")).await;
    }
    c.query("INSERT INTO acct VALUES(1,100),(2,100)").await;
    // Wait for async secondary Commit2pc on cell-3 to settle before sending raw ExecPrewrite RPC.
    assert_eq!(
        c.query("SELECT * FROM acct ORDER BY id").await["rows"],
        json!([[1, 100], [2, 100]])
    );
    let m = d.catalog.get_cached("default", "default", "acct").unwrap();
    let pk = encode_mvcc_row_logical_key(&encode_pk_suffix(&[Datum::Int64(1)]));
    let sts = d.tso.allocate().await.unwrap().as_u64();
    let request = |id| {
        DistRpcReq::ExecPrewrite(ExecPrewriteReq {
            target: simpledb_router::dist_txn::meta_target(&m),
            expected_epoch: m.partition_epoch,
            start_ts: sts,
            primary_key: pk.clone(),
            primary_partition: 1,
            ttl_ms: 100,
            use_async_commit: false,
            secondaries: vec![],
            min_commit_ts: sts + 1,
            is_1pc: false,
            op: DistWriteOp::SqlStatements(vec![(
                format!("UPDATE acct SET bal=110 WHERE id={id}"),
                vec![],
            )]),
        })
    };
    let res = d.rpc_cell("cell-3", &request(2)).await.unwrap();
    assert!(matches!(res,DistRpcResp::Prewritten(_,_,ref a,_) if a==&[1]));
    tokio::time::sleep(Duration::from_millis(160)).await;
    c.query("DROP TABLE other").await;
    assert_eq!(
        c.query("SELECT * FROM acct ORDER BY id").await["rows"],
        json!([[1, 100], [2, 100]])
    );
    assert!(d.rpc_cell("cell-2", &request(1)).await.is_err());
    c.shutdown().await;
}

#[tokio::test]
#[ignore = "requires live etcd"]
async fn subscribed_catalog_and_leases_survive_bootstrap_outage() {
    let (d1, d2) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
    let p = standalone_node(&d1).await;
    let p2 = start_primary_node(
        "127.0.0.1:0".parse().unwrap(),
        "cell-2",
        StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: d2.path().to_string_lossy().into_owned(),
            },
            ..Default::default()
        },
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await
    .unwrap();
    let cfg = CoordinatorConfig::Etcd(EtcdConfig {
        endpoints: std::env::var("SIMPLEDB_TEST_ETCD_ENDPOINTS")
            .unwrap()
            .split(',')
            .map(String::from)
            .collect(),
        prefix: format!("/test/{}", uuid::Uuid::new_v4()),
        cell_id: "cell-1".into(),
        ..Default::default()
    });
    let a = router(&p, Some(cfg.clone())).await;
    let b = router(&p, Some(cfg)).await;
    for r in [&a, &b] {
        r.state
            .directory
            .upsert_cell("cell-2".into(), p2.url(), vec![]);
    }
    run(
        &a,
        "CREATE TABLE healthy(id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 2",
    )
    .await;
    let cache = &b.state.dist.as_ref().unwrap().catalog;
    tokio::time::timeout(Duration::from_secs(4), async {
        while cache.get_cached("default", "default", "healthy").is_none() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("watch publishes without a query");
    run(&a, "INSERT INTO healthy VALUES (1,11)").await;
    let archive = Client::new()
        .post(format!("{}/v1/router/distributed/backup", a.url()))
        .json(&json!({"tenant":"default"}))
        .send()
        .await
        .unwrap();
    assert_eq!(archive.status(), 200, "{}", archive.text().await.unwrap());
    run(&b, "DROP TABLE healthy").await;
    let result = Client::new()
        .post(format!("{}/v1/router/distributed/restore", a.url()))
        .body(archive.bytes().await.unwrap())
        .send()
        .await
        .unwrap();
    assert_eq!(result.status(), 200, "{}", result.text().await.unwrap());
    assert_eq!(
        run(&b, "SELECT * FROM healthy").await["rows"],
        json!([[1, 11]])
    );
    let clock = &b.state.dist.as_ref().unwrap().tso;
    let marker = clock.allocate().await.unwrap().as_u64();
    let reader = clock.bootstrap.enter(None, false).await.unwrap();
    let store = clock.bootstrap.etcd.as_ref().unwrap();
    assert_eq!(store.collect_until(marker - 1).await.unwrap(), marker - 1);
    let history = clock.bootstrap.enter(Some(marker), false).await.unwrap();
    reader.release().await;
    assert_eq!(store.collect_until(marker + 1).await.unwrap(), marker - 1);
    history.release().await;
    p.shutdown().await;
    let body = json!({"sql":"UPDATE healthy SET v=v+1 WHERE id=1"});
    let mut commit = None;
    for router in [&a, &b] {
        let response = Client::new()
            .post(format!("{}/v1/query", router.url()))
            .header("Idempotency-Key", "healthy-on-cell-2")
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200, "{}", response.text().await.unwrap());
        assert_eq!(
            response.headers().contains_key("x-idempotency-replayed"),
            commit.is_some()
        );
        let row = response.json::<Value>().await.unwrap();
        assert_eq!(*commit.get_or_insert(row["lsn"].clone()), row["lsn"]);
    }
    assert_eq!(
        run(&b, "SELECT v FROM healthy WHERE id=1").await["rows"],
        json!([[12]])
    );
    a.shutdown().await;
    b.shutdown().await;
    p2.shutdown().await;
}

#[tokio::test]
async fn rebalance_moves_only_when_load_improves() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query(
        "CREATE TABLE weights(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6",
    )
    .await;
    c.query("INSERT INTO weights VALUES (0,10),(3,20),(6,30),(9,40)")
        .await;
    let path = "/v1/router/distributed/rebalance";
    for (dry, expected) in [(true, 1), (false, 1), (true, 0)] {
        let (status, body) = post(&c.url(), path, json!({"tenant":"default","dry_run":dry})).await;
        assert_eq!(status, 200, "{body}");

        assert_eq!(body["moves"].as_array().unwrap().len(), expected);
        assert_eq!(
            c.query("SELECT SUM(v) FROM weights").await["rows"],
            json!([[100]])
        );
    }
    assert_eq!(
        c.query("SELECT v FROM weights WHERE id=3").await["rows"],
        json!([[20]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn rebalance_discards_a_move_that_loses_its_gain_during_planning() {
    use simpledb_server::internal_dist::{bincode_decode_rpc, wire::DistReadOp};

    let c = ThreeCellCluster::start(false, false).await;
    c.query(
        "CREATE TABLE changing(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6",
    )
    .await;
    c.query("INSERT INTO changing VALUES (0,10),(3,20)").await;
    let before = c.query("SHOW PARTITIONS FROM changing").await;
    let url = format!("{}{INTERNAL_DIST_RPC_PATH}", c.primaries[2].url());
    let client = c.client.clone();
    let router = c.url();
    // Insert into the proposed destination after the weight snapshot. The
    // benefit from moving one of the two equally sized partitions disappears.
    let handler = move |body: Bytes| {
        let (url, client, router) = (url.clone(), client.clone(), router.clone());
        async move {
            let stats = matches!(
                bincode_decode_rpc::<DistRpcReq>(&body).unwrap(),
                DistRpcReq::PartialRead(_, _, _, _, DistReadOp::PartitionWeights(..))
            );
            let reply = client
                .post(url)
                .body(body)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap();
            if stats {
                let (status, result) = post(
                    &router,
                    "/v1/query",
                    json!({"sql":"INSERT INTO changing VALUES (1,30)"}),
                )
                .await;
                assert_eq!(status, 200, "{result}");
            }
            reply
        }
    };
    let sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    let app = axum::Router::new().route(INTERNAL_DIST_RPC_PATH, axum::routing::post(handler));
    let listener = tokio::spawn(async move { axum::serve(sock, app).await.unwrap() });
    c.router
        .state
        .directory
        .upsert_cell("cell-3".into(), format!("http://{addr}"), vec![]);
    let (status, body) = post(
        &c.url(),
        "/v1/router/distributed/rebalance",
        json!({"tenant":"default","dry_run":false}),
    )
    .await;
    assert_eq!(status, 200, "{body}");
    assert_eq!(body["moves"], json!([]));
    assert_eq!(
        c.query("SHOW PARTITIONS FROM changing").await["rows"],
        before["rows"]
    );
    assert_eq!(
        c.query("SELECT * FROM changing ORDER BY id").await["rows"],
        json!([[0, 10], [1, 30], [3, 20]])
    );
    listener.abort();
    c.shutdown().await;
}

#[tokio::test]
async fn index_lookups_match_scan_and_recheck_predicates() {
    let c = ThreeCellCluster::start(true, false).await;
    c.query("CREATE TABLE ix(id BIGINT PRIMARY KEY,v VARCHAR(40) COLLATE utf8mb4_unicode_ci,n BIGINT, KEY by_n(n)) PARTITION BY HASH(id) PARTITIONS 6").await;
    let ts = c
        .query("INSERT INTO ix VALUES(1,'a',21),(2,'b',21),(3,'c',32),(4,'d',21)")
        .await["lsn"]
        .clone();
    let sql = "SELECT id FROM ix WHERE n=21 ORDER BY id DESC LIMIT 2 OFFSET 1";
    assert_eq!(
        c.query(&format!("EXPLAIN DISTRIBUTED {sql}")).await["rows"][0][1],
        "LocalIndexLookup"
    );
    assert_eq!(c.query(sql).await["rows"], json!([[2], [1]]));
    c.query("CREATE GLOBAL UNIQUE INDEX by_v ON ix(v)").await;
    let sql = "SELECT id FROM ix WHERE v='A'";
    assert_eq!(
        c.query(&format!("EXPLAIN DISTRIBUTED {sql}")).await["rows"][0][1],
        "GlobalIndexLookup"
    );
    assert_eq!(c.query(sql).await["rows"], json!([[1]]));
    assert_eq!(
        c.query_params("SELECT n FROM ix WHERE v=?", json!(["B"]))
            .await["rows"],
        json!([[21]])
    );
    assert_eq!(
        c.query("SELECT n FROM ix WHERE v='A' AND id>1").await["rows"],
        json!([])
    );
    c.query("UPDATE ix SET v='z' WHERE id=1").await;
    assert_eq!(c.query(sql).await["rows"], json!([]));
    assert_eq!(
        post(&c.url(), "/v1/query", json!({"sql":sql,"as_of_lsn":ts}))
            .await
            .1["rows"],
        json!([[1]])
    );
    c.query("CREATE GLOBAL INDEX by_count ON ix(n)").await;
    c.query("CREATE TABLE tags(id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("CREATE GLOBAL INDEX by_tag ON tags(n)").await;
    c.query("INSERT INTO tags VALUES(1,5),(2,5),(3,9)").await;
    assert_eq!(
        c.query("SELECT id FROM tags WHERE n=5 ORDER BY id").await["rows"],
        json!([[1], [2]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn colocated_replay_uses_one_atomic_commit() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE one(id BIGINT PRIMARY KEY,n BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    let d = c.router.state.dist.as_ref().unwrap();
    let count = || d.tx_1pc_total.load(std::sync::atomic::Ordering::Relaxed);
    let before = count();
    let mut first = None;
    for _ in 0..2 {
        let r = c
            .client
            .post(format!("{}/v1/query", c.url()))
            .header("Idempotency-Key", "once")
            .json(&json!({"sql":"INSERT INTO one VALUES(0,1)"}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), 200);
        let body: Value = r.json().await.unwrap();
        assert_eq!(*first.get_or_insert(body["lsn"].clone()), body["lsn"]);
    }
    assert_eq!(count() - before, 1);
    assert_eq!(c.query("SELECT * FROM one").await["rows"], json!([[0, 1]]));
    c.shutdown().await;
}

#[tokio::test]
async fn global_pitr_restores_multiple_cells_indexes_and_large_values() {
    let src = ThreeCellCluster::start(false, false).await;
    src.query("CREATE TABLE balances(id BIGINT PRIMARY KEY, v BIGINT, note TEXT) PARTITION BY HASH(id) PARTITIONS 6").await;
    src.query(
        "CREATE TABLE audit(id BIGINT PRIMARY KEY, v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    src.query("CREATE GLOBAL UNIQUE INDEX uniq_v ON balances(v)")
        .await;
    let large = "abc".repeat(3000);
    src.query_params(
        "INSERT INTO balances VALUES(1,10,?),(2,20,'small')",
        json!([large]),
    )
    .await;
    let pin = begin(&src).await;
    let ts = src.query("INSERT INTO audit VALUES (0,100)").await["lsn"]
        .as_u64()
        .unwrap();
    // Keep one key's history across page boundaries, with a tombstone at
    // the head and the point-in-time value on the last page.
    for version in 0..5 {
        src.query_params(
            "UPDATE balances SET note=? WHERE id=2",
            json!([format!("{version}{}", "x".repeat(1 << 20))]),
        )
        .await;
    }
    let (status,v)=src.tx_batch(json!([{"sql":"UPDATE balances SET v=11 WHERE id=1"},{"sql":"DELETE FROM balances WHERE id=2"},{"sql":"INSERT INTO audit VALUES(2,200)"}])).await;
    assert_eq!(status, 200, "{v}");
    let archive = src
        .post(
            "/v1/router/distributed/backup",
            &json!({"tenant":"default"}),
        )
        .await;
    assert_eq!(archive.status(), 200, "{}", archive.text().await.unwrap());
    let low = archive.headers()["x-db-pitr-from"]
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let high = archive.headers()["x-db-pitr-through"]
        .to_str()
        .unwrap()
        .parse::<u64>()
        .unwrap();
    assert!(low <= ts && ts < high, "{low} {ts} {high}");
    let bytes = archive.bytes().await.unwrap();
    assert_eq!(finish(&src, &pin, "rollback").await, 200);
    src.shutdown().await;
    for target in [ts, high] {
        let mut dest = ThreeCellCluster::start(false, false).await;
        let url = format!("{}/v1/router/distributed/restore", dest.url());
        let restore = |data: Bytes, time: u64| {
            dest.client
                .post(&url)
                .header("x-db-as-of-lsn", time)
                .body(data)
                .send()
        };
        let mut corrupt = bytes.to_vec();
        *corrupt.last_mut().unwrap() ^= 1;
        assert_eq!(restore(corrupt.into(), target).await.unwrap().status(), 400);
        assert_eq!(
            restore(bytes.slice(..bytes.len() - 1), target)
                .await
                .unwrap()
                .status(),
            400
        );
        for t in [low - 1, high + 1] {
            assert_eq!(restore(bytes.clone(), t).await.unwrap().status(), 400);
        }
        let result = restore(bytes.clone(), target).await.unwrap();
        assert_eq!(result.status(), 200, "{}", result.text().await.unwrap());
        assert_eq!(restore(bytes.clone(), target).await.unwrap().status(), 409);
        restart(&mut dest).await;
        let early = target == ts;
        if early {
            assert_eq!(
                dest.query("SELECT note FROM balances WHERE id=2").await["rows"],
                json!([["small"]])
            );
        }
        assert_eq!(
            dest.query("SELECT id,v FROM balances ORDER BY id").await["rows"],
            if early {
                json!([[1, 10], [2, 20]])
            } else {
                json!([[1, 11]])
            }
        );
        assert_eq!(
            dest.query("SELECT SUM(v) FROM audit").await["rows"],
            if early {
                json!([[100]])
            } else {
                json!([[300]])
            }
        );
        let n = if early { 10 } else { 11 };
        assert_eq!(
            dest.query(&format!("SELECT note FROM balances WHERE v={n}"))
                .await["rows"],
            json!([[large]])
        );
        assert_eq!(
            dest.query_raw(&format!("INSERT INTO balances VALUES (5,{n},'x')"))
                .await
                .0,
            409
        );
        dest.shutdown().await;
    }
}

#[tokio::test]
async fn global_pitr_streams_a_single_cell_larger_than_one_rpc() {
    let src = ThreeCellCluster::start(false, false).await;
    src.query(
        "CREATE TABLE docs(id BIGINT PRIMARY KEY, body TEXT) PARTITION BY HASH(id) PARTITIONS 1",
    )
    .await;
    const ROW_BYTES: usize = 128 << 10;
    const ROWS: usize = 17 * 32;
    let value = "z".repeat(ROW_BYTES);
    for start in (0..ROWS).step_by(32) {
        let tuples = (start..start + 32)
            .map(|n| format!("({n},?)"))
            .collect::<Vec<_>>()
            .join(",");
        src.query_params(
            &format!("INSERT INTO docs VALUES {tuples}"),
            json!(vec![&value; 32]),
        )
        .await;
    }
    let backup = src
        .post(
            "/v1/router/distributed/backup",
            &json!({"tenant":"default"}),
        )
        .await;
    assert_eq!(backup.status(), 200, "{}", backup.text().await.unwrap());
    let dest = ThreeCellCluster::start(false, false).await;
    let restored = dest
        .client
        .post(format!("{}/v1/router/distributed/restore", dest.url()))
        .body(reqwest::Body::wrap_stream(backup.bytes_stream()))
        .send()
        .await
        .unwrap();
    assert_eq!(restored.status(), 200, "{}", restored.text().await.unwrap());
    assert_eq!(restored.json::<Value>().await.unwrap()["rows"], ROWS);
    assert_eq!(
        dest.query("SELECT COUNT(*), SUM(id) FROM docs").await["rows"],
        json!([[ROWS, ROWS * (ROWS - 1) / 2]])
    );
    for id in [0, 31, 32, ROWS - 1] {
        let r = dest
            .query(&format!("SELECT body FROM docs WHERE id={id}"))
            .await;
        assert_eq!(r["rows"][0][0].as_str().unwrap().len(), ROW_BYTES);
        assert!(r["rows"][0][0] == value);
    }
    src.shutdown().await;
    dest.shutdown().await;
}

#[tokio::test]
async fn global_pitr_publishes_more_than_a_hundred_tables_together() {
    let src = ThreeCellCluster::start(false, false).await;
    for n in 0..101 {
        src.query(&format!(
            "CREATE TABLE t{n}(id BIGINT PRIMARY KEY) PARTITION BY HASH(id) PARTITIONS 1"
        ))
        .await;
    }
    src.query("INSERT INTO t100 VALUES (99)").await;
    let backup = src
        .post(
            "/v1/router/distributed/backup",
            &json!({"tenant":"default"}),
        )
        .await;
    assert_eq!(backup.status(), 200, "{}", backup.text().await.unwrap());
    let bytes = backup.bytes().await.unwrap();
    src.shutdown().await;
    let dest = ThreeCellCluster::start(false, false).await;
    let restored = dest
        .client
        .post(format!("{}/v1/router/distributed/restore", dest.url()))
        .body(bytes)
        .send()
        .await
        .unwrap();
    assert_eq!(restored.status(), 200, "{}", restored.text().await.unwrap());
    assert_eq!(
        dest.query("SELECT COUNT(*) FROM t0").await["rows"],
        json!([[0]])
    );
    assert_eq!(
        dest.query("SELECT * FROM t100").await["rows"],
        json!([[99]])
    );
    dest.shutdown().await;
}

#[tokio::test]
async fn automatic_balance_relocates_without_client_trigger() {
    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE skew(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 6")
        .await;
    c.query("INSERT INTO skew VALUES (0,10),(3,20)").await;
    let r = start_router_node_with_options(
        "127.0.0.1:0".parse().unwrap(),
        c.primaries[0].url(),
        vec![],
        RouterOptions {
            default_cell_id: Some("cell-1".into()),
            distributed: Some(DistributedConfig {
                enabled: true,
                rebalance_interval_secs: 1,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    for (i, primary) in c.primaries.iter().enumerate().take(3).skip(1) {
        r.state
            .directory
            .upsert_cell(format!("cell-{}", i + 1), primary.url(), vec![]);
    }
    let cache = &r.state.dist.as_ref().unwrap().catalog;
    tokio::time::timeout(Duration::from_secs(6), async {
        while cache
            .get_cached("default", "default", "skew")
            .unwrap()
            .partition_epoch
            == 1
        {
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(
        c.query("SELECT * FROM skew ORDER BY id").await["rows"],
        json!([[0, 10], [3, 20]])
    );
    r.shutdown().await;
    c.shutdown().await;
}

#[tokio::test]
async fn local_and_partitioned_scans_agree_on_keys_and_top_k() {
    let c = ThreeCellCluster::start(false, false).await;
    for (name, part) in [
        ("here", ""),
        ("spread", " PARTITION BY HASH(id) PARTITIONS 6"),
    ] {
        c.query(&format!("CREATE TABLE {name}(id BIGINT PRIMARY KEY,v BIGINT,label VARCHAR(40) COLLATE utf8mb4_unicode_ci){part}")).await;
        c.query(&format!("INSERT INTO {name} VALUES (0,NULL,'00'),(1,-100,'A'),(2,90,'a'),(3,-2,'Z'),(4,1,'z'),(5,70,'bb'),(6,45,'BB'),(7,-40,'e'),(8,123,'f'),(9,0,'zzz')")).await;
    }
    for projection in [
        "id,v FROM _ ORDER BY v ASC LIMIT 4 OFFSET 1",
        "id,v FROM _ ORDER BY v DESC LIMIT 4 OFFSET 2",
        "id FROM _ WHERE label='a' ORDER BY id",
        "MIN(label),MAX(label),COUNT(DISTINCT label) FROM _",
        "id FROM _ WHERE id=1.5",
    ] {
        let q = |tbl: &str| {
            format!(
                "SELECT {}",
                projection.replace("FROM _", &format!("FROM {tbl}"))
            )
        };
        let local = c.query(&q("here")).await;
        assert_eq!(
            c.query(&q("spread")).await["rows"],
            local["rows"],
            "{projection}"
        );
    }
    for _ in 0..2 {
        assert_eq!(
            c.query_params("SELECT id FROM spread WHERE id=?", json!([1.5]))
                .await["rows"],
            json!([])
        );
        assert_eq!(
            c.query_params("UPDATE spread SET v=? WHERE id=?", json!([22, 1.5]))
                .await["rows_affected"],
            0
        );
    }
    assert_eq!(
        c.query("SELECT v FROM spread WHERE id=1").await["rows"],
        json!([[-100]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn abandoned_generation_is_removed_and_late_load_is_fenced() {
    use simpledb_catalog::ddl::{DdlAction, DdlEntry, DdlJob};
    use simpledb_common::codec::{encode_table_all_data_prefix, prefix_end};
    use simpledb_server::dist_control::Control;
    let mut c = ThreeCellCluster::start(false, false).await;
    c.query(
        "CREATE TABLE durable(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3",
    )
    .await;
    c.query("INSERT INTO durable VALUES(0,17),(1,18)").await;
    let d = c.router.state.dist.as_ref().unwrap().clone();
    let old = d
        .catalog
        .get_cached("default", "default", "durable")
        .unwrap();
    let guard = d.tso.bootstrap.enter(None, true).await.unwrap();
    let next = d.catalog.store().alloc_global_table_id().await.unwrap();
    let mut draft = old.schema.clone();
    let spec = draft.partition.as_mut().unwrap();
    spec.previous_storage_id = old.physical_id();
    spec.storage_id = next;
    spec.placements[1].cell_id = "cell-1".into();
    let job = DdlJob {
        id: d.tso.allocate().await.unwrap().as_u64(),
        version: guard.version,
        cells: vec!["cell-1".into(), "cell-2".into(), "cell-3".into()],
        entries: vec![DdlEntry {
            tenant: "default".into(),
            db: "default".into(),
            name: "durable".into(),
            table_id: draft.table_id,
            before: old.physical_id(),
            after: next,
        }],
    };
    let request =
        |action| DistRpcReq::Control(Control::Ddl(guard.key().to_owned(), job.clone(), action));
    d.rpc_cell("cell-1", &request(DdlAction::Prepare))
        .await
        .unwrap();
    // Only the partition that changes owner should travel through the Router.
    let copy = |cell: &str| DistRpcReq::CopyGenerationPage {
        job: job.id,
        source: simpledb_router::dist_txn::meta_target(&old),
        dest: draft.clone(),
        cell: cell.into(),
        snapshot: job.id,
        after: None,
        start_ts: job.id,
    };
    let local = copy("cell-1");
    let DistRpcResp::CopiedPage {
        high,
        moved,
        next: None,
        ..
    } = d.rpc_cell("cell-1", &local).await.unwrap()
    else {
        panic!("expected one local page");
    };
    assert!(high > job.id && moved.is_empty());
    let DistRpcResp::CopiedPage {
        moved, next: None, ..
    } = d.rpc_cell("cell-2", &copy("cell-2")).await.unwrap()
    else {
        panic!("expected one moved page");
    };
    assert_eq!(moved, vec![vec![Datum::Int64(1), Datum::Int64(18)]]);
    let load = DistRpcReq::LoadGeneration(
        job.id,
        "default".into(),
        draft,
        "cell-1".into(),
        high,
        moved,
    );
    d.rpc_cell("cell-1", &load).await.unwrap();
    let engine = c.primaries[0].state.current_runtime().sql.storage().clone();
    let scope = simpledb_storage::TenantScopedStorage::new(engine.clone(), old.tenant_id);
    let prefix = encode_table_all_data_prefix(old.tenant_id, next);
    let end = prefix_end(&prefix).unwrap();
    let empty = || async {
        scope
            .scan_limit(&prefix, &end, engine.visible_lsn(), 1)
            .await
            .unwrap()
            .is_empty()
    };
    assert!(!empty().await);
    let late = request(DdlAction::Finish);
    guard.release().await;
    restart(&mut c).await;
    let survivor = c.router.state.dist.as_ref().unwrap();
    assert_eq!(
        c.query("SELECT * FROM durable ORDER BY id").await["rows"],
        json!([[0, 17], [1, 18]])
    );
    assert!(empty().await);
    assert!(survivor.rpc_cell("cell-1", &local).await.is_err());
    assert!(survivor.rpc_cell("cell-1", &load).await.is_err());
    assert!(survivor.rpc_cell("cell-1", &late).await.is_err());
    assert!(empty().await);
    c.shutdown().await;
}

#[tokio::test]
async fn backfill_allows_reads_and_unrelated_writes_but_fences_every_index_writer() {
    use simpledb_catalog::ddl::{DdlAction, DdlEntry, DdlJob};
    use simpledb_server::dist_control::Control;
    let mut c = ThreeCellCluster::start(false, false).await;
    for table in ["moving", "other_table"] {
        c.query(&format!(
            "CREATE TABLE {table}(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3"
        )).await;
    }
    c.query("CREATE GLOBAL UNIQUE INDEX by_v ON moving(v)")
        .await;
    c.query("INSERT INTO moving VALUES(1,10)").await;
    let tx_id = begin(&c).await;
    assert_eq!(
        tx(&c, &tx_id, "UPDATE moving SET v=11 WHERE id=1").await.0,
        200
    );
    assert_eq!(
        tx(&c, &tx_id, "INSERT INTO other_table VALUES(1,2)")
            .await
            .0,
        200
    );
    let d = c.router.state.dist.as_ref().unwrap();
    let guard = d.tso.bootstrap.enter(None, true).await.unwrap();
    // Simulate a rebalance of just the backing index. The base table is absent
    // from the DDL journal, so checking only the statement's target would fail.
    let index = d
        .catalog
        .cached_tables()
        .into_iter()
        .find(|m| m.schema.name.starts_with("__gidx_"))
        .unwrap();
    let job = DdlJob {
        id: d.tso.allocate().await.unwrap().as_u64(),
        version: guard.version,
        cells: vec!["cell-1".into(), "cell-2".into(), "cell-3".into()],
        entries: vec![DdlEntry {
            tenant: index.tenant_slug.clone(),
            db: index.db_name.clone(),
            name: index.schema.name.clone(),
            table_id: index.schema.table_id,
            before: index.physical_id(),
            after: index.physical_id(),
        }],
    };
    let ddl = |act| Control::Ddl(guard.key().into(), job.clone(), act);
    let store = &d.tso.bootstrap;
    store.number(ddl(DdlAction::Prepare)).await.unwrap();
    store.number(ddl(DdlAction::OpenCopy)).await.unwrap();
    assert_eq!(
        c.query("SELECT id FROM moving WHERE v=10").await["rows"],
        json!([[1]])
    );
    c.query("INSERT INTO other_table VALUES(2,20)").await;
    assert_eq!(c.query_raw("INSERT INTO moving VALUES(2,20)").await.0, 409);
    let batch = json!([
        {"sql":"UPDATE other_table SET v=0 WHERE id=2"},
        {"sql":"UPDATE moving SET v=0 WHERE id=1"}
    ]);
    assert_eq!(c.tx_batch(batch).await.0, 409);
    assert_eq!(finish(&c, &tx_id, "commit").await, 409);
    let borrow = |key: &str| DistRpcReq::Control(Control::EnterCopy(key.into()));
    assert!(matches!(
        d.rpc_cell("cell-1", &borrow("held")).await.unwrap(),
        DistRpcResp::PendingDdl(Some(_))
    ));
    store.number(ddl(DdlAction::CloseCopy)).await.unwrap();
    assert!(matches!(
        d.rpc_cell("cell-1", &borrow("late")).await.unwrap(),
        DistRpcResp::PendingDdl(None)
    ));
    assert_eq!(store.number(Control::CopyDrained).await.unwrap(), 0);
    let publish = DdlAction::Publish(vec![(*index).clone()], job.id);
    assert!(store.number(ddl(publish)).await.is_err());
    store.number(Control::Leave("held".into())).await.unwrap();
    assert_eq!(store.number(Control::CopyDrained).await.unwrap(), 1);
    store.number(ddl(DdlAction::Finish)).await.unwrap();
    guard.release().await;
    assert_eq!(
        c.query("SELECT * FROM moving").await["rows"],
        json!([[1, 10]])
    );
    assert_eq!(
        c.query("SELECT * FROM other_table").await["rows"],
        json!([[2, 20]])
    );
    // A replacement bootstrap can fence a dead owner immediately, but it must
    // not mistake the surviving request for an owner-only lease.
    let owner = store.enter(None, true).await.unwrap();
    let interrupted = DdlJob {
        id: d.tso.allocate().await.unwrap().as_u64(),
        ..job
    };
    for action in [DdlAction::Prepare, DdlAction::OpenCopy] {
        store
            .number(Control::Ddl(
                owner.key().into(),
                interrupted.clone(),
                action,
            ))
            .await
            .unwrap();
    }
    assert!(matches!(
        d.rpc_cell("cell-1", &borrow("survivor")).await.unwrap(),
        DistRpcResp::PendingDdl(Some(_))
    ));
    c.primaries.remove(0).shutdown().await;
    drop(owner);
    c.primaries.insert(0, standalone_node(&c._dirs[0]).await);
    restart(&mut c).await;
    let next = c.router.state.dist.as_ref().unwrap();
    let takeover = DistRpcReq::Control(Control::Enter {
        key: "takeover".into(),
        snapshot: None,
        exclusive: true,
    });
    assert!(matches!(
        next.rpc_cell("cell-1", &takeover).await,
        Err(simpledb_common::DbError::WriteConflict(_))
    ));
    assert!(matches!(
        next.rpc_cell("cell-1", &borrow("after-restart"))
            .await
            .unwrap(),
        DistRpcResp::PendingDdl(None)
    ));
    c.shutdown().await;
}

#[tokio::test]
async fn published_drop_completes_after_router_loss_without_removing_recreated_table() {
    use simpledb_catalog::ddl::{DdlAction, DdlEntry, DdlJob};
    use simpledb_server::dist_control::Control;
    let mut c = ThreeCellCluster::start(false, false).await;
    let sql =
        "CREATE TABLE recycle(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3";
    c.query(sql).await;
    c.query("CREATE GLOBAL UNIQUE INDEX by_v ON recycle(v)")
        .await;
    c.query("INSERT INTO recycle VALUES(1,10),(2,20)").await;
    let d = c.router.state.dist.as_ref().unwrap().clone();
    let guard = d.tso.bootstrap.enter(None, true).await.unwrap();
    let entries = d
        .catalog
        .cached_tables()
        .iter()
        .map(|m| DdlEntry {
            tenant: m.tenant_slug.clone(),
            db: m.db_name.clone(),
            name: m.schema.name.clone(),
            table_id: m.schema.table_id,
            before: m.physical_id(),
            after: 0,
        })
        .collect::<Vec<_>>();
    assert_eq!(entries.len(), 2);
    let job = DdlJob {
        id: d.tso.allocate().await.unwrap().as_u64(),
        version: guard.version,
        cells: vec!["cell-1".into(), "cell-2".into(), "cell-3".into()],
        entries,
    };
    for action in [DdlAction::Prepare, DdlAction::Publish(vec![], job.id)] {
        d.rpc_cell(
            "cell-1",
            &DistRpcReq::Control(Control::Ddl(guard.key().into(), job.clone(), action)),
        )
        .await
        .unwrap();
    }
    let apply = DistRpcReq::ApplyDdl(
        job.id,
        job.entries.into_iter().map(|e| (e, None)).collect(),
        true,
    );
    d.rpc_cell("cell-2", &apply).await.unwrap();
    // Lose the bootstrap's in-memory owner as well as the Router. A pending
    // journal permits recovery, but must not unpin an older reader's snapshot.
    d.tso
        .bootstrap
        .number(Control::Pin("old_reader".into(), job.id))
        .await
        .unwrap();
    c.primaries.remove(0).shutdown().await;
    drop(guard);
    c.primaries.insert(0, standalone_node(&c._dirs[0]).await);
    restart(&mut c).await;
    c.query(sql).await;
    c.query("INSERT INTO recycle VALUES(1,11)").await;
    let survivor = c.router.state.dist.as_ref().unwrap();
    let floor = survivor
        .tso
        .bootstrap
        .number(Control::Gc(job.id + 1))
        .await
        .unwrap();
    assert!(floor < job.id);
    assert!(survivor.rpc_cell("cell-2", &apply).await.is_err());
    assert_eq!(
        c.query("SELECT * FROM recycle").await["rows"],
        json!([[1, 11]])
    );
    c.shutdown().await;
}

#[tokio::test]
async fn unique_backfill_rejects_duplicate_in_later_batch_and_can_retry() {
    // A single Cell puts both copies in the same physical index, with
    // more than one complete load batch between the conflicting rows.
    let dir = tempfile::tempdir().unwrap();
    let p = standalone_node(&dir).await;
    let r = router(&p, None).await;
    run(
        &r,
        "CREATE TABLE candidate(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 1",
    )
    .await;
    for start in [0, 400, 800] {
        let values = (start..start + 400)
            .map(|i| format!("({i},{i})"))
            .collect::<Vec<_>>()
            .join(",");
        run(&r, &format!("INSERT INTO candidate VALUES {values}")).await;
    }
    run(&r, "INSERT INTO candidate VALUES (1200,0)").await;
    let ddl = "CREATE GLOBAL UNIQUE INDEX uq_v ON candidate(v)";
    let (code, body) = post(&r.url(), "/v1/query", json!({"sql":ddl})).await;
    assert_eq!(code, 409, "{body}");
    assert_eq!(
        run(&r, "SELECT COUNT(*) FROM candidate WHERE v=0").await["rows"],
        json!([[2]])
    );
    run(&r, "DELETE FROM candidate WHERE id=1200").await;
    run(&r, ddl).await;
    assert_eq!(
        run(&r, "SELECT id FROM candidate WHERE v=1199").await["rows"],
        json!([[1199]])
    );
    r.shutdown().await;
    p.shutdown().await;
}

#[tokio::test]
async fn reads_keep_their_snapshot_when_lock_resolution_hits_wal_backpressure() {
    use axum::{Router, routing::post};
    use simpledb_common::DbError;
    use std::sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    };

    let c = ThreeCellCluster::start(false, false).await;
    c.query("CREATE TABLE lag(id BIGINT PRIMARY KEY,v BIGINT) PARTITION BY HASH(id) PARTITIONS 3")
        .await;
    c.query("INSERT INTO lag VALUES (1,42)").await;
    let snapshots = Arc::new(Mutex::new(Vec::new()));
    let stalled = Arc::new(AtomicBool::new(false));
    let (seen, persist) = (snapshots.clone(), stalled.clone());
    let url = format!("{}{INTERNAL_DIST_RPC_PATH}", c.primaries[1].url());
    let client = c.client.clone();
    // Let the real Cell handle the retry. Simulate the first lock having
    // been resolved independently while our status request was rejected.
    let handler = move |body: Bytes| {
        let (seen, persist) = (seen.clone(), persist.clone());
        let (url, client) = (url.clone(), client.clone());
        async move {
            let error =
                match simpledb_server::internal_dist::bincode_decode_rpc::<DistRpcReq>(&body)
                    .unwrap()
                {
                    DistRpcReq::PartialRead(_, _, ts, ..) => {
                        let mut reads = seen.lock().unwrap();
                        reads.push(ts);
                        (reads.len() == 1 || persist.load(Ordering::Acquire)).then(|| {
                            DbError::KeyLocked {
                                primary_key_hex: "00".into(),
                                primary_partition: 1,
                                start_ts: 1,
                                ttl_ms: 3000,
                            }
                        })
                    }
                    DistRpcReq::CheckTxnStatus(_, _, 1, ..) => {
                        Some(DbError::ServerBusy("WAL commit queue at capacity".into()))
                    }
                    _ => None,
                };
            if let Some(err) = error {
                return Bytes::from(bincode::serialize(&Err::<DistRpcResp, _>(err)).unwrap());
            }
            client
                .post(url)
                .header("content-type", "application/octet-stream")
                .body(body)
                .send()
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
        }
    };
    let sock = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = sock.local_addr().unwrap();
    let app = Router::new().route(INTERNAL_DIST_RPC_PATH, post(handler));
    let listener = tokio::spawn(async move { axum::serve(sock, app).await.unwrap() });
    c.router
        .state
        .directory
        .upsert_cell("cell-2".into(), format!("http://{addr}"), vec![]);
    let sql = "SELECT v FROM lag WHERE id=1";
    assert_eq!(c.query(sql).await["rows"], json!([[42]]));
    {
        let reads = snapshots.lock().unwrap();
        assert!(
            reads.len() >= 2 && reads[0] != 0 && reads.iter().all(|t| *t == reads[0]),
            "{reads:?}"
        );
    }
    stalled.store(true, Ordering::Release);
    assert_eq!(c.query_raw(sql).await.0, 503);
    listener.abort();
    c.shutdown().await;
}
