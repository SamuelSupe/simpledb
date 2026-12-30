use simpledb_common::native::META;
use simpledb_server::native::{self, Options, Running};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::time::{sleep, timeout};
use uuid::Uuid;

async fn isolated(options: Options) -> simpledb_common::DbResult<Running> {
    let store = simpledb_storage::ObjectStoreClient::new(
        &simpledb_common::config::ObjectStoreConfig::Memory,
    )?;
    native::start_with_store(options, store).await
}

#[path = "support/native.rs"]
mod support;
use support::*;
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
    // The scheduler takes differences between consecutive reports. A cached
    // disk sample must not also freeze the cumulative CPU clock.
    if let Some((lower_bound, _)) = simpledb_common::cgroup::cpu_usage() {
        let (usage, _) = servers[&1].cluster.info().cpu.unwrap();
        assert!(usage >= lower_bound, "stale CPU sample {usage} < {lower_bound}");
    }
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
    assert!(leader.purge_log_files().is_err());
    assert_eq!(view, discover(&servers[&4]).await);
    let again = isolated(config(&spec, &root, id, false)).await.unwrap();
    assert!(leader.status().fault.is_some());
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
    let record_key = simpledb_common::codec::encode_row_key_from_pk_bytes(7, 1, b"record");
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
            key: record_key.clone(),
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
                key: record_key,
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
    c.begin_change_with_retry(job, change).await.unwrap();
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

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires isolated MinIO"]
async fn s3_schema_redo_requires_every_participant_and_survives_coordinator_exit() {
    use native::{DataRead, DataReply};
    use simpledb_catalog::native::admission::{Change, Definitions};
    use simpledb_common::{codec, native::Mode};
    use simpledb_storage::{
        WriteOp,
        engine::native::{Action, gate::Rewrite},
    };
    let (root, s, mut nodes) = real_cluster(Mode::Balanced).await;
    let origin = nodes[&1].cluster.clone();
    let replacement = nodes[&2].cluster.clone();
    let key = codec::encode_row_key_from_pk_bytes(1, 77, b"row");
    let rows = vec![WriteOp::Put {
        key: key.clone(),
        value: "new".into(),
    }];
    let digest = Rewrite::digest(&rows).unwrap();
    for commit in [false, true] {
        let snapshot = origin.snapshot(0, None, false).await.unwrap();
        let id = Uuid::new_v4();
        let change = Change::Rewrite {
            expected: snapshot.ticket.schema,
            definitions: Definitions([(77, Some(vec![2]))].into()),
            plan: Rewrite {
                tenant: 1,
                start: snapshot.ts,
                commit: snapshot.ticket.guard.next_commit(snapshot.ts).unwrap(),
                parts: [(2, digest), (3, digest)].into(),
            },
        };
        let job = origin.begin_change_with_retry(id, change).await.unwrap();
        assert!(
            origin
                .write_group(
                    2,
                    Action::Stage(
                        job.barrier.clone(),
                        vec![WriteOp::Delete { key: key.clone() }]
                    )
                )
                .await
                .is_err()
        );
        origin
            .write_group(2, Action::Stage(job.barrier.clone(), rows.clone()))
            .await
            .unwrap();
        assert!(origin.finish_change(id, true).await.is_err());
        // The metadata job exists, but a missing participant cannot be
        // mistaken for a completed operation even from a different ingress.
        assert!(
            timeout(
                Duration::from_millis(80),
                replacement.confirm_change(&job, true)
            )
            .await
            .is_err()
        );
        assert!(origin.read_barrier(2, &snapshot, vec![]).await.is_err());
        if commit {
            origin
                .write_group(3, Action::Stage(job.barrier.clone(), rows.clone()))
                .await
                .unwrap();
            nodes.remove(&1).unwrap().shutdown().await;
        }
        timeout(Duration::from_secs(20), async {
            loop {
                if let Ok(j) = replacement.finish_change(id, commit).await {
                    assert!(j.final_at.is_some());
                    break;
                }
                sleep(Duration::from_millis(120)).await
            }
        })
        .await
        .unwrap();
        // A caller which lost the reply may still have the initial
        // undecided job. Resolve, without replaying the row rewrite.
        let resolved = nodes[&3]
            .cluster
            .confirm_change(&job, commit)
            .await
            .unwrap();
        assert!(resolved.final_at.is_some());
        assert_eq!(resolved.finished.len(), 3);
        assert!(replacement.confirm_change(&job, !commit).await.is_err());
        let mut wrong = job.clone();
        wrong.barrier.begin.index += 1;
        assert!(replacement.confirm_change(&wrong, commit).await.is_err());
        assert!(replacement.finish_change(id, !commit).await.is_err());
        for g in [2, 3] {
            let DataReply::Point(row) = replacement
                .read_group(
                    g,
                    DataRead::Point {
                        key: key.clone(),
                        ts: None,
                    },
                )
                .await
                .unwrap()
            else {
                panic!()
            };
            assert_eq!(row.map(|(_, b)| b), commit.then(|| "new".into()));
        }
    }
    drop((origin, replacement, s));
    teardown(root, nodes).await;
}

#[tokio::test]
async fn native_projected_join_advances_an_empty_page_and_scopes_the_cursor() {
    use simpledb_common::{
        Datum, codec,
        config::{ObjectStoreConfig, StorageConfig},
        native::Position,
    };
    use simpledb_consensus::StateMachine;
    use simpledb_sql::dist_cell::{CellBudget, join::JoinScan};
    use simpledb_storage::{
        ObjectStoreClient, WriteOp,
        engine::native::{Action, BatchCommand, DataMachine, ResultData},
    };

    let s = spec();
    let g = s.groups().nth(1).unwrap();
    let m = DataMachine::new(
        &s,
        g.clone(),
        StorageConfig::default(),
        ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap(),
        None,
    )
    .await
    .unwrap();
    let apply = async |index, action| {
        let cmd = bincode::serialize(&m.command(1, action)).unwrap();
        let bytes = m
            .apply(
                Position {
                    index,
                    term: 1,
                    group: g.uuid,
                },
                &cmd,
            )
            .await
            .unwrap();
        bincode::deserialize::<simpledb_common::DbResult<ResultData>>(&bytes)
            .unwrap()
            .unwrap();
    };
    apply(
        1,
        Action::Initialize {
            bootstrap: s.bootstrap_id,
            digest: s.digest(),
        },
    )
    .await;
    let key = |id| {
        codec::encode_row_key_from_pk_bytes(1, 7, &codec::encode_pk_suffix(&[Datum::Int64(id)]))
    };
    let writes = (1..=131_075)
        .map(|id| WriteOp::Put {
            key: key(id),
            value: codec::encode_row_inline_datums(&[Datum::Int64(id), Datum::Int64(2 * id)]),
        })
        .collect();
    apply(
        2,
        Action::Batch(BatchCommand {
            request: Uuid::new_v4(),
            tenant: 1,
            expected_lsn: 0,
            schema: 1,
            round: 1,
            epoch: 1,
            timestamp: 100,
            unix_ms: 1,
            writes,
        }),
    )
    .await;
    let schema=serde_json::from_value::<simpledb_catalog::TableSchema>(serde_json::json!({
        "table_id":7,"db_id":1,"name":"t","columns":[
        {"col_id":1,"name":"id","data_type":"BigInt","nullable":false,"auto_increment":false},
        {"col_id":2,"name":"val","data_type":"BigInt","nullable":false,"auto_increment":false}],
        "primary_key":["id"],"has_implicit_rowid":false,"indexes":[],"next_col_id":3,"next_index_id":1,
        "blob_inline_threshold_bytes":4096,"schema_version":1
    })).unwrap();
    let scan = JoinScan::from_parts("t".into(), vec![0], vec!["val > 262144".into()])
        .compile(&schema)
        .unwrap();
    let view = m.view();
    let (first, after) = scan
        .direct_page(&view, &schema, 1, 100, None, CellBudget::new())
        .await
        .unwrap();
    assert!(first.is_empty());
    let last = after.unwrap();
    let (next, end) = scan
        .direct_page(&view, &schema, 1, 100, Some(&last), CellBudget::new())
        .await
        .unwrap();
    assert_eq!(
        next,
        (131073..=131075)
            .map(|i| vec![Datum::Int64(i)])
            .collect::<Vec<_>>()
    );
    assert!(end.is_none());
    assert!(
        scan.direct_page(&view, &schema, 2, 100, Some(&last), CellBudget::new())
            .await
            .is_err()
    );
    assert!(
        scan.direct_page(&view, &schema, 1, 101, None, CellBudget::new())
            .await
            .is_err()
    );
    let slice = JoinScan::from_parts("t".into(), vec![1], vec!["id >= 4095 AND id < 4097".into()])
        .compile(&schema)
        .unwrap();
    let (rows, none) = slice
        .direct_page(&view, &schema, 1, 100, None, CellBudget::new())
        .await
        .unwrap();
    assert_eq!(rows, [vec![Datum::Int64(8190)], vec![Datum::Int64(8192)]]);
    assert!(none.is_none());

    let mut qos = simpledb_sql::QueryQos::new(
        &simpledb_common::TenantContext::default_tenant(),
        Duration::from_secs(30),
        Arc::default(),
    );
    let all = JoinScan::from_parts("t".into(), vec![0, 1], vec![])
        .compile(&schema)
        .unwrap();
    let (chunk, pos) = all
        .direct_page(&view, &schema, 1, 100, None, CellBudget::from_qos(&qos))
        .await
        .unwrap();
    assert!(!chunk.is_empty() && chunk.len() < 131_072);
    assert_eq!(pos, Some(key(chunk.len() as i64)));
    assert!(qos.peak_reserved_bytes() > 0);
    assert_eq!(qos.used_bytes(), 0);
    qos.deadline = std::time::Instant::now();
    assert!(matches!(
        all.direct_page(
            &view,
            &schema,
            1,
            100,
            pos.as_ref(),
            CellBudget::from_qos(&qos)
        )
        .await,
        Err(simpledb_common::DbError::QueryLimitExceeded(_))
    ));

    // A prefix bound on a composite PK must include zero and 0xff bytes
    // in the second column but no row belonging to the next prefix.
    let mut pair = schema.clone();
    pair.table_id = 8;
    pair.primary_key.push("val".to_owned());
    pair.columns[1].data_type = simpledb_common::DataType::Blob;
    let blob = Datum::Bytes(vec![0, 255, 0].into());
    let mut writes = Vec::new();
    for id in [3, 4, 5] {
        let row = [Datum::Int64(id), blob.clone()];
        writes.push(WriteOp::Put {
            key: codec::encode_row_key_from_pk_bytes(1, 8, &codec::encode_pk_suffix(&row)),
            value: codec::encode_row_inline_datums(&row),
        });
    }
    apply(
        3,
        Action::Batch(BatchCommand {
            request: Uuid::new_v4(),
            tenant: 1,
            expected_lsn: 1,
            schema: 1,
            round: 1,
            epoch: 1,
            timestamp: 101,
            unix_ms: 2,
            writes,
        }),
    )
    .await;
    let by_prefix = JoinScan::from_parts("t".into(), vec![1], vec!["id = 4".into()])
        .compile(&pair)
        .unwrap();
    assert!(by_prefix.pk_range().is_some());
    let (rows, end) = by_prefix
        .direct_page(&m.view(), &pair, 1, 101, None, CellBudget::new())
        .await
        .unwrap();
    assert_eq!(rows, [vec![blob]]);
    assert!(end.is_none());
}
