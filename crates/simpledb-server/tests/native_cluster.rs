use simpledb_common::native::{ClusterSpec, META};
use simpledb_server::native::{self, Options, Running};
use std::{collections::BTreeMap, path::Path, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

async fn isolated(options: Options) -> simpledb_common::DbResult<Running> {
    let store = simpledb_storage::ObjectStoreClient::new(
        &simpledb_common::config::ObjectStoreConfig::Memory,
    )?;
    native::start_with_store(options, store).await
}

fn spec() -> Arc<ClusterSpec> {
    let mut s = ClusterSpec::parse(include_bytes!(
        "../../../deploy/native/cluster.example.json"
    ))
    .unwrap();
    let mut n = s.nodes[0].clone();
    n.id = 4;
    n.store_id = Uuid::new_v4();
    n.host = "db-4".into();
    n.sql = "http://127.0.0.1:19004".into();
    n.meta = false;
    s.nodes.push(n);
    let ports = (0..4)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    for (n, socket) in s.nodes.iter_mut().zip(&ports) {
        n.internal = format!("http://{}", socket.local_addr().unwrap());
    }
    Arc::new(s)
}
fn config(spec: &Arc<ClusterSpec>, root: &Path, node: u64, bootstrap: bool) -> Options {
    Options {
        spec: spec.clone(),
        dir: root.join(node.to_string()),
        node,
        bootstrap,
        internal_bind: None,
        key: vec![27; 32],
        tls: None,
    }
}
async fn discover(service: &Running) -> simpledb_catalog::native::Directory {
    timeout(Duration::from_secs(14), async {
        loop {
            if let Ok(view) = service.cluster.directory().await {
                return view;
            }
            sleep(Duration::from_millis(70)).await;
        }
    })
    .await
    .unwrap()
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_quorum_remote_discovery_failover_and_missing_disk() {
    let spec = spec();
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut servers = BTreeMap::new();
    for id in [1, 4] {
        servers.insert(id, isolated(config(&spec, &root, id, true)).await.unwrap());
    }
    assert!(servers[&1].cluster.directory().await.is_err());
    assert!(servers[&4].cluster.net.peer(META).is_none());
    assert!(!servers[&1].cluster.info().sql_ready);
    for id in [2, 3] {
        servers.insert(id, isolated(config(&spec, &root, id, true)).await.unwrap());
    }
    let view = discover(&servers[&4]).await;
    assert_eq!(view.placements.len(), 4);
    assert_eq!(view, discover(&servers[&1]).await);
    let leader = servers
        .values()
        .find_map(|s| s.cluster.net.peer(META).filter(|p| p.status().is_leader()))
        .unwrap();
    let id = leader.status().peer;
    leader.checkpoint().await.unwrap();
    servers.remove(&id).unwrap().shutdown().await;
    assert_eq!(view, discover(&servers[&4]).await);
    let again = isolated(config(&spec, &root, id, false)).await.unwrap();
    assert_eq!(view, discover(&again).await);
    let info = native::inspect(&servers[&4].cluster.net, id).await.unwrap();
    assert_eq!(info.identity, view.identity);
    assert!(!info.sql_ready);
    let wrong = native::network(&spec, 4, &[17; 32], None).unwrap();
    assert!(native::inspect(&wrong, id).await.is_err());
    again.shutdown().await;
    for (_, node) in servers {
        node.shutdown().await;
    }
    std::fs::remove_dir_all(root.join(id.to_string()).join("meta")).unwrap();
    assert!(isolated(config(&spec, &root, id, true)).await.is_err());
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn remote_group_commit_replay_and_read_barrier() {
    use native::{DataRead, DataReply};
    use simpledb_storage::{
        WriteOp,
        engine::native::{Action, BatchCommand, ResultData},
    };
    let spec = spec();
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut servers = BTreeMap::new();
    for id in 1..=4 {
        servers.insert(id, isolated(config(&spec, &root, id, true)).await.unwrap());
    }
    let router = servers[&4].cluster.clone();
    let ready = || async {
        timeout(Duration::from_secs(25), async {
            loop {
                if let Ok(DataReply::Progress(_, f)) =
                    router.read_group(2, DataRead::Progress).await
                    && f.initialized.is_some()
                {
                    break;
                }
                sleep(Duration::from_millis(80)).await;
            }
        })
        .await
        .unwrap();
    };
    ready().await;
    let input = BatchCommand {
        request: Uuid::new_v4(),
        tenant: 7,
        round: 1,
        schema: 1,
        epoch: 1,
        expected_lsn: 0,
        timestamp: 123,
        unix_ms: 42,
        writes: vec![WriteOp::Put {
            key: "record".into(),
            value: "first".into(),
        }],
    };
    let result = router
        .write_group(2, Action::Batch(input.clone()))
        .await
        .unwrap();
    let ResultData::Written(ack) = result else {
        panic!()
    };
    assert_eq!(ack.lsn, 1);
    let old = servers
        .iter()
        .find_map(|(&id, s)| {
            s.cluster
                .net
                .peer(2)
                .filter(|p| p.status().is_leader())
                .map(|_| id)
        })
        .unwrap();
    assert!(
        servers[&old]
            .cluster
            .net
            .peer(2)
            .unwrap()
            .checkpoint()
            .await
            .is_err()
    );
    servers.remove(&old).unwrap().shutdown().await;
    ready().await;
    let DataReply::Resolution(found) = router
        .read_group(2, DataRead::Resolve(input.request))
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(found.as_ref(), Some(&ack));
    let ResultData::Written(retry) = router.write_group(2, Action::Batch(input)).await.unwrap()
    else {
        panic!()
    };
    assert_eq!(retry, ack);
    let DataReply::Point(value) = router
        .read_group(
            2,
            DataRead::Point {
                key: "record".into(),
                ts: None,
            },
        )
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(value, Some((123, "first".into())));
    servers.insert(
        old,
        isolated(config(&spec, &root, old, false)).await.unwrap(),
    );
    timeout(Duration::from_secs(15), async {
        while !servers[&old]
            .cluster
            .local_machine(2)
            .is_ok_and(|m| m.cursor().lsn == 1)
        {
            sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap();
    drop(router);
    for s in servers.into_values() {
        s.shutdown().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires an isolated S3-compatible bucket"]
async fn s3_base_requires_every_initial_replica_then_rebuilds_offline() {
    let mut conf = (*spec()).clone();
    conf.nodes.truncate(3);
    conf.dr.root = format!(
        "{}/{}",
        std::env::var("SIMPLEDB_TEST_S3").unwrap(),
        Uuid::new_v4()
    );
    let spec = Arc::new(conf);
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut nodes = BTreeMap::new();
    for id in 1..=2 {
        nodes.insert(
            id,
            native::start(config(&spec, &root, id, true)).await.unwrap(),
        );
    }
    discover(&nodes[&1]).await;
    assert!(nodes[&1].cluster.recovery().await.unwrap().active.is_none());
    assert!(native::verify_baseline(spec.clone()).await.is_err());
    nodes.insert(
        3,
        native::start(config(&spec, &root, 3, true)).await.unwrap(),
    );
    let ready = timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(r) = nodes[&1].cluster.recovery().await
                && r.active.is_some()
            {
                break r;
            }
            sleep(Duration::from_millis(150)).await;
        }
    })
    .await
    .unwrap();
    let leader = ready.grant.unwrap().node;
    let old = nodes.remove(&leader).unwrap();
    old.shutdown().await;
    let other = nodes.values().next().unwrap();
    let again = timeout(Duration::from_secs(25), async {
        loop {
            if let Ok(r) = other.cluster.recovery().await
                && r.grant.unwrap().node != leader
            {
                break r;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(again.active, ready.active);
    for s in nodes.into_values() {
        s.shutdown().await;
    }
    std::fs::remove_dir_all(&root).unwrap();
    let rebuilt = native::verify_baseline(spec.clone()).await.unwrap();
    assert_eq!(rebuilt.identity, spec.identity);
    assert_eq!(rebuilt.positions.len(), 4);
    assert_eq!(rebuilt.limits, ready.limits);
    assert_eq!(rebuilt.sequence, 1);
}

async fn real_cluster(
    mode: simpledb_common::native::Mode,
) -> (std::path::PathBuf, Arc<ClusterSpec>, BTreeMap<u64, Running>) {
    let mut s = (*spec()).clone();
    s.nodes.truncate(3);
    s.dr.mode = mode;
    s.dr.root = format!(
        "{}/{}",
        std::env::var("SIMPLEDB_TEST_S3").unwrap(),
        Uuid::new_v4()
    );
    let s = Arc::new(s);
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        nodes.insert(
            id,
            native::start(config(&s, &root, id, true)).await.unwrap(),
        );
    }
    timeout(Duration::from_secs(35), async {
        loop {
            if let Ok(r) = nodes[&1].cluster.recovery().await
                && r.active.is_some()
            {
                break;
            }
            sleep(Duration::from_millis(100)).await
        }
    })
    .await
    .unwrap();
    (root, s, nodes)
}
async fn teardown(root: std::path::PathBuf, nodes: BTreeMap<u64, Running>) {
    for s in nodes.into_values() {
        s.shutdown().await;
    }
    std::fs::remove_dir_all(root).unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "uses an isolated real S3 prefix"]
async fn s3_windows_protection_schema_and_election() {
    use native::Demand;
    use simpledb_catalog::native::admission::{CatalogCache, Change, Definitions, Query, Reply};
    use simpledb_common::native::Mode;
    use std::time::Instant;
    let (root, s, mut nodes) = real_cluster(Mode::Balanced).await;
    let leader = nodes[&1]
        .cluster
        .recovery()
        .await
        .unwrap()
        .grant
        .unwrap()
        .node;
    let server = &nodes[&leader].cluster;
    let c = nodes[&(leader % 3 + 1)].cluster.clone();
    let mut previous = 0;
    for logged in [true, false] {
        let start = Instant::now();
        let before = server.clock_stats();
        for _ in 0..32 {
            let t = c
                .timestamp(Demand {
                    floor: previous,
                    count: 2,
                    logged,
                    ..Default::default()
                })
                .await
                .unwrap();
            assert!(t.first > previous && t.first % 2 == 0);
            previous = t.last();
        }
        let proposals = server.clock_stats().proposals - before.proposals;
        println!(
            "timestamp logged={logged} us_per_call={} proposals={proposals}/32",
            start.elapsed().as_micros() / 32
        );
        if logged {
            assert_eq!(proposals, 32)
        } else {
            assert!(proposals < 10)
        }
    }
    let before = server.clock_stats();
    let mut out = futures::future::join_all((0..128).map(|_| c.timestamp(Demand::default())))
        .await
        .into_iter()
        .map(|r| r.unwrap().first)
        .collect::<Vec<_>>();
    out.sort();
    out.dedup();
    assert_eq!(out.len(), 128);
    assert!(out[0] > previous);
    let after = server.clock_stats();
    println!(
        "concurrent timestamp batches={} calls=128 proposals={}",
        after.batches - before.batches,
        after.proposals - before.proposals
    );
    assert!(after.batches - before.batches < 128);
    assert!(
        c.timestamp(Demand {
            floor: u64::MAX,
            ..Default::default()
        })
        .await
        .is_err()
    );
    let mut earlier = None;
    for per_reader in [true, false] {
        let mut m = 0;
        let mut d = 0;
        let before = server.net.peer(META).unwrap().status().applied;
        for _ in 0..24 {
            let start = Instant::now();
            let read = c.snapshot(0, None, per_reader).await.unwrap();
            m += start.elapsed().as_micros();
            let start = Instant::now();
            let (_, f) = c.read_barrier(2, &read, vec![10]).await.unwrap();
            assert!(f.read_floor >= read.ts && f.read_floor < read.ticket.guard.exclusive);
            d += start.elapsed().as_micros();
            earlier = Some(read);
        }
        println!(
            "per_reader={per_reader} admission_us={} D_barrier_us={} M_entries={}/24",
            m / 24,
            d / 24,
            server.net.peer(META).unwrap().status().applied - before
        );
    }
    let old = earlier.unwrap();
    let job = Uuid::new_v4();
    let change = Change::Schema {
        expected: old.ticket.schema,
        definitions: Definitions(BTreeMap::from([(10, Some(b"accounts".to_vec()))])),
    };
    c.begin_change(job, change).await.unwrap();
    let final_job = c.finish_change(job, true).await.unwrap();
    assert_eq!(final_job.finished.len(), 3);
    assert!(c.finish_change(job, false).await.is_err());
    assert!(c.read_barrier(2, &old, vec![10]).await.is_err());
    c.read_barrier(2, &old, vec![11]).await.unwrap();
    let mut cache = CatalogCache::default();
    let Reply::Catalog(feed) = c
        .admission_query(Query::Catalog {
            cursor: None,
            tables: Default::default(),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    cache.accept(s.identity, feed).unwrap();
    assert_eq!(cache.objects[&10], b"accounts");
    let Reply::Catalog(filtered) = c
        .admission_query(Query::Catalog {
            cursor: Some((s.identity, 1)),
            tables: [11].into(),
        })
        .await
        .unwrap()
    else {
        panic!()
    };
    assert_eq!(filtered.version, 2);
    assert!(filtered.updates[0].values.0.is_empty());
    assert!(cache.accept(s.identity, filtered).is_err());
    assert!(cache.cursor.is_none());
    let last = c.clock_state().await.unwrap();
    drop(old);
    nodes.remove(&leader).unwrap().shutdown().await;
    let t = timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(t) = c.timestamp(Demand::default()).await {
                break t;
            }
            sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .unwrap();
    assert!(t.first >= last.next);
    assert_eq!(t.schema, 2);
    teardown(root, nodes).await;
}
