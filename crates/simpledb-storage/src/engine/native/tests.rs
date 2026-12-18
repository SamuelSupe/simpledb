use super::*;
use simpledb_common::native::ClusterSpec;

fn spec(mode: Mode) -> ClusterSpec {
    let mut s = ClusterSpec::parse(include_bytes!(
        "../../../../../deploy/native/cluster.example.json"
    ))
    .unwrap();
    s.dr.mode = mode;
    s
}
async fn machine(s: &ClusterSpec, store: Osc) -> Arc<DataMachine> {
    DataMachine::new(
        s,
        s.groups().nth(1).unwrap(),
        StorageConfig::default(),
        store,
        None,
    )
    .await
    .unwrap()
}
fn pos(m: &DataMachine, i: u64) -> Position {
    Position {
        group: m.group.uuid,
        index: i,
        term: 3,
    }
}
async fn step(m: &DataMachine, i: u64, op: Action) -> R<ResultData> {
    let cmd = m.command(3, op);
    bincode::deserialize(
        &m.apply(pos(m, i), &bincode::serialize(&cmd).unwrap())
            .await
            .unwrap(),
    )
    .unwrap()
}
fn protect(m: &DataMachine, through: u64) -> Action {
    Action::Protect(Published {
        strict_delta: false,
        identity: m.identity,
        sequence: through,
        round: 1,
        manifest: [8; 32],
        through: BTreeMap::from([(m.group.uuid, through)]),
    })
}
fn batch(n: u64) -> BatchCommand {
    BatchCommand {
        request: Uuid::new_v4(),
        tenant: 1,
        expected_lsn: n - 1,
        schema: 1,
        epoch: 1,
        round: 1,
        timestamp: 100 + n,
        unix_ms: 9,
        writes: vec![WriteOp::Put {
            key: B::from_static(b"key"),
            value: B::from(n.to_string()),
        }],
    }
}
async fn init(s: &ClusterSpec, m: &DataMachine) {
    step(
        m,
        2,
        Action::Initialize {
            bootstrap: s.bootstrap_id,
            digest: s.digest(),
        },
    )
    .await
    .unwrap();
}
#[tokio::test]
async fn strict_waits_for_proof_and_rejects_stale_writers() {
    let s = spec(Mode::Strict);
    let m = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    init(&s, &m).await;
    let b = batch(1);
    let first = step(&m, 3, Action::Batch(b.clone())).await.unwrap();
    let dedup = step(&m, 4, Action::Batch(b.clone())).await.unwrap();
    let (ResultData::Written(x), ResultData::Written(y)) = (first, dedup) else {
        panic!()
    };
    assert_eq!(x, y);
    let mut conflict = b.clone();
    conflict.writes.clear();
    assert!(step(&m, 5, Action::Batch(conflict)).await.is_err());
    assert!(matches!(
        m.execute(pos(&m, 6), m.command(2, Action::Batch(batch(2)))),
        Err(E::WriterFenced)
    ));
    let c = m.cursor();
    assert_eq!((c.lsn, c.visible_lsn, c.protected_lsn), (1, 0, 0));
    assert!(m.view().get_raw(b"key", 101).await.is_err());
    assert!(m.checkpoint(pos(&m, 6)).await.unwrap().is_none());
    step(&m, 7, Action::Batch(batch(2))).await.unwrap();
    step(&m, 8, protect(&m, 3)).await.unwrap();
    assert_eq!(m.view().get_raw(b"key", 101).await.unwrap().unwrap(), "1");
    assert!(m.view().get_raw(b"key", 102).await.is_err());
    assert!(step(&m, 9, protect(&m, 2)).await.is_err());
    step(&m, 10, protect(&m, 7)).await.unwrap();
    assert_eq!(m.view().get_raw(b"key", 102).await.unwrap().unwrap(), "2");
    assert_eq!(m.cursor().debt, 0);
    let snapshot = m.checkpoint(pos(&m, 10)).await.unwrap().unwrap();
    let copy = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    copy.restore(pos(&copy, 10), &snapshot).await.unwrap();
    assert_eq!(copy.receipt(b.request).unwrap(), x);
    assert_eq!(
        copy.view().get_raw(b"key", 101).await.unwrap().unwrap(),
        "1"
    );
}
#[tokio::test]
async fn flush_snapshot_keeps_history_tail_and_manifest() {
    let s = spec(Mode::Balanced);
    let dir = tempfile::tempdir().unwrap();
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::LocalFs {
        root: dir.path().to_str().unwrap().into(),
    })
    .unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    step(&m, 3, Action::Batch(batch(1))).await.unwrap();
    let view = m.view();
    assert_eq!(view.get_raw(b"key", 101).await.unwrap().unwrap(), "1");
    step(&m, 4, Action::Freeze { through: 1 }).await.unwrap();
    let upload = m.plan_flush().await.unwrap().unwrap();
    upload.upload().await.unwrap();
    upload.upload().await.unwrap();
    let file = upload.plan.files[0].1.clone();
    step(&m, 5, Action::Batch(batch(2))).await.unwrap();
    assert!(view.get_raw(b"key", 102).await.is_err());
    step(&m, 6, Action::Install(upload.plan.clone()))
        .await
        .unwrap();
    assert!(
        step(&m, 7, Action::Install(upload.plan.clone()))
            .await
            .is_err()
    );
    assert!(step(&m, 8, Action::Retire(file.clone())).await.is_err());
    assert!(m.checkpoint(pos(&m, 8)).await.unwrap().is_none());
    step(&m, 9, protect(&m, 8)).await.unwrap();
    let image = m.checkpoint(pos(&m, 9)).await.unwrap().unwrap();
    let follower = machine(&s, store.clone()).await;
    follower.stage(pos(&m, 9), &image).await.unwrap();
    follower.restore(pos(&m, 9), &image).await.unwrap();
    assert_eq!(follower.manifest().manifest_id, 1);
    for (ts, result) in [(101, "1"), (102, "2")] {
        assert_eq!(
            follower.view().get_raw(b"key", ts).await.unwrap().unwrap(),
            result
        );
    }
    let mut bad = image.clone();
    bad[40] ^= 1;
    assert!(follower.restore(pos(&m, 9), &bad).await.is_err());
    store
        .put(&file.path, B::from_static(b"changed"))
        .await
        .unwrap();
    assert!(follower.stage(pos(&m, 9), &image).await.is_err());
    assert_eq!(follower.cursor().visible_lsn, 2);
}

#[tokio::test]
async fn persisted_reader_survives_restart_and_reserves_space_for_an_odd_commit() {
    use simpledb_common::native::ClockGuard;
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    step(
        &m,
        3,
        Action::Activate {
            decision: Position {
                group: m.meta,
                index: 2,
                term: 1,
            },
        },
    )
    .await
    .unwrap();
    let proof = ClockGuard {
        identity: s.identity,
        revision: 1,
        exclusive: 5000,
    };
    step(
        &m,
        4,
        Action::ReadFloor {
            proof,
            observed: 4990,
        },
    )
    .await
    .unwrap();
    let floor = m.cursor().read_floor;
    assert!(floor >= 4990 && proof.next_commit(floor).unwrap() + 1 < 5000);
    assert!(
        step(
            &m,
            5,
            Action::ReadFloor {
                proof,
                observed: 4998
            }
        )
        .await
        .is_err()
    );
    let bytes = m.export(pos(&m, 5), false).unwrap().unwrap();
    let copy = machine(&s, store).await;
    copy.restore(pos(&copy, 5), &bytes).await.unwrap();
    assert!(copy.check_write(floor).is_err());
    copy.check_write(proof.next_commit(floor).unwrap()).unwrap();
    assert!(copy.check_write(4999).is_err());
}

#[tokio::test]
async fn cell_range_estimates_and_workers_use_visible_row_keyspace() {
    use simpledb_common::codec as cd;
    let s = spec(Mode::Balanced);
    let m = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    init(&s, &m).await;
    for n in 1..=2 {
        let mut b = batch(n);
        b.writes = (0..33u32)
            .map(|i| WriteOp::Put {
                key: cd::encode_row_key_from_pk_bytes(1, 9, &i.to_be_bytes()),
                value: B::from(vec![i as u8, n as u8]),
            })
            .collect();
        step(&m, n + 2, Action::Batch(b)).await.unwrap();
    }
    let scan = crate::PercolatorStorage::new(Arc::new(m.view()));
    let prefix = |table| cd::encode_mvcc_write_subtag_prefix(1, table, cd::MVCC_SUBTAG_ROW);
    let count = |p: &B| scan.approx_row_entries(1, 9, p, &cd::prefix_end(p).unwrap());
    assert!(count(&prefix(9)).unwrap() >= 33);
    let other = prefix(8);
    assert_eq!(
        scan.approx_row_entries(1, 8, &other, &cd::prefix_end(&other).unwrap())
            .unwrap(),
        0
    );
    let p = prefix(9);
    let e = cd::prefix_end(&p).unwrap();
    let splits = scan.split_row_ranges(1, 9, &p, &e, 4).await.unwrap();
    assert!(splits.len() > 1);
    for version in 1..=2 {
        let mut rows = vec![];
        for (lo, hi) in &splits {
            scan.mvcc_visit_raw_values(1, 9, lo, hi, 100 + version, false, |row| {
                rows.push(row.to_vec());
                Ok(true)
            })
            .await
            .unwrap();
        }
        assert_eq!(
            rows,
            (0..33u8)
                .map(|i| vec![i, version as u8])
                .collect::<Vec<_>>()
        );
    }
}

#[tokio::test]
async fn follower_must_have_installed_release_even_if_data_index_is_current() {
    use simpledb_common::native::ClockGuard;
    let s = spec(Mode::Strict);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let leader = machine(&s, store.clone()).await;
    let follower = machine(&s, store).await;
    let b = batch(1);
    for m in [&leader, &follower] {
        init(&s, m).await;
        step(
            m,
            3,
            Action::Activate {
                decision: Position {
                    group: m.meta,
                    index: 2,
                    term: 1,
                },
            },
        )
        .await
        .unwrap();
        step(m, 4, Action::Batch(b.clone())).await.unwrap();
    }
    let read = gate::Access {
        instance: Uuid::new_v4(),
        ts: 101,
        proof: ClockGuard {
            identity: s.identity,
            revision: 1,
            exclusive: 5000,
        },
        schema: 1,
        epoch: 1,
        tables: Vec::new(),
    };
    step(&leader, 5, protect(&leader, 4)).await.unwrap();
    let required = leader.cursor();
    assert_eq!(follower.cursor().lsn, required.lsn);
    assert!(matches!(
        follower.certified_view(&read, &required),
        Err(E::ServerBusy(_))
    ));
    step(&follower, 5, protect(&follower, 4)).await.unwrap();
    let view = follower.certified_view(&read, &required).unwrap();
    assert_eq!(view.get_raw(b"key", 101).await.unwrap().unwrap(), "1");
}
