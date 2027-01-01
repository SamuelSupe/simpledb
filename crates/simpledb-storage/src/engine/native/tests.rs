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
fn tk(tenant: u64, suffix: &[u8]) -> B {
    let mut v = Vec::with_capacity(9 + suffix.len());
    v.push(NS_TENANT);
    v.extend_from_slice(&tenant.to_be_bytes());
    v.extend_from_slice(suffix);
    B::from(v)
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
            key: tk(1, b"key"),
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
    let k = tk(1, b"key");
    assert!(m.view().get_raw(&k, 101).await.is_err());
    assert!(m.checkpoint(pos(&m, 6)).await.unwrap().is_none());
    step(&m, 7, Action::Batch(batch(2))).await.unwrap();
    step(&m, 8, protect(&m, 3)).await.unwrap();
    assert_eq!(m.view().get_raw(&k, 101).await.unwrap().unwrap(), "1");
    assert!(m.view().get_raw(&k, 102).await.is_err());
    assert!(step(&m, 9, protect(&m, 2)).await.is_err());
    step(&m, 10, protect(&m, 7)).await.unwrap();
    assert_eq!(m.view().get_raw(&k, 102).await.unwrap().unwrap(), "2");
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
        copy.view().get_raw(&k, 101).await.unwrap().unwrap(),
        "1"
    );
}
#[tokio::test]
async fn conditional_insert_binds_snapshot_row_and_receipt_before_apply() {
    use simpledb_common::{codec, native::ClockGuard};
    use transaction::{Participant, Plan, Protocol, Step};
    let s = spec(Mode::Balanced);
    let m = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    init(&s, &m).await;
    let decision = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision }).await.unwrap();
    let key = codec::encode_row_key_from_pk_bytes(1, 7, b"pk");
    let insert = |start| {
        let id = Uuid::new_v4();
        let writes = vec![
            WriteOp::Put {
                key: key.clone(),
                value: B::from_static(b"first"),
            },
            WriteOp::Put {
                key: codec::encode_idem_key(
                    1,
                    &codec::tx_receipt_idem_key(&id.simple().to_string()),
                ),
                value: codec::encode_idem_value(12345, b"OK"),
            },
        ];
        Step::Start {
            plan: Plan {
                id,
                start,
                tenant: 1,
                instance: Uuid::new_v4(),
                round: 1,
                schema: 1,
                tables: vec![],
                guard: ClockGuard {
                    identity: m.identity,
                    revision: 1,
                    exclusive: 5000,
                },
                protocol: Protocol::One,
                primary: m.group.id,
                participants: BTreeMap::from([(
                    m.group.id,
                    Participant::new(m.group.uuid, 1, &writes).unwrap(),
                )]),
                created_ms: 1,
                resolve_after_ms: 60_000,
                key_baselines: BTreeMap::new(),
            },
            writes,
            expected_lsn: 0,
            min_commit: 0,
        }
    };
    let mut first = insert(100);
    m.validate_transaction(&mut first).await.unwrap();
    m.check_insert_absent(&first, &key).await.unwrap();
    assert!(
        m.check_insert_absent(&first, &B::from_static(b"other"))
            .await
            .is_err()
    );
    let mut tampered = first.clone();
    if let Step::Start { writes, .. } = &mut tampered {
        writes[0] = WriteOp::Put {
            key: key.clone(),
            value: B::from_static(b"replacement"),
        };
    }
    assert!(m.check_insert_absent(&tampered, &key).await.is_err());
    step(&m, 4, Action::Transaction(Box::new(first.clone())))
        .await
        .unwrap();
    assert!(m.completed_step(&first).is_some());
    assert!(m.completed_step(&tampered).is_none());
    assert!(matches!(
        m.validate_transaction(&mut insert(100)).await,
        Err(E::WriteConflict(_))
    ));
    let mut duplicate = insert(102);
    m.validate_transaction(&mut duplicate).await.unwrap();
    assert!(matches!(
        m.check_insert_absent(&duplicate, &key).await,
        Err(E::DuplicateKey(_))
    ));
    step(&m, 5, Action::Freeze { through: 1 }).await.unwrap();
    let upload = m.plan_flush().await.unwrap().unwrap();
    upload.upload().await.unwrap();
    step(&m, 6, Action::Install(upload.plan)).await.unwrap();
    let mut reinsert = insert(104);
    let probe = m.prefetch_insert(&reinsert, &key).await.unwrap();
    assert!(matches!(
        m.validate_insert(&mut reinsert, &key, Some(&probe)).await,
        Err(E::DuplicateKey(_))
    ));
    let mut delete = batch(2);
    delete.timestamp = 103;
    delete.writes = vec![WriteOp::Delete { key: key.clone() }];
    step(&m, 7, Action::Batch(delete)).await.unwrap();
    // The earlier lookup is now stale. A tombstone permits insertion.
    m.validate_insert(&mut reinsert, &key, Some(&probe))
        .await
        .unwrap();
    let mut concurrent = insert(104);
    let missing = m.prefetch_insert(&concurrent, &key).await.unwrap();
    step(&m, 8, Action::Transaction(Box::new(reinsert)))
        .await
        .unwrap();
    // Reusing an absence across an intervening commit would lose an update.
    assert!(matches!(
        m.validate_insert(&mut concurrent, &key, Some(&missing))
            .await,
        Err(E::WriteConflict(_))
    ));
}
#[tokio::test]
async fn point_result_distinguishes_tombstones_and_never_caches_large_values() {
    let s = spec(Mode::Balanced);
    let m = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    init(&s, &m).await;
    let k = tk(1, b"key");
    let absent = tk(1, b"absent");
    step(&m, 3, Action::Batch(batch(1))).await.unwrap();
    let mut removed = batch(2);
    removed.writes = vec![WriteOp::Delete {
        key: k.clone(),
    }];
    step(&m, 4, Action::Batch(removed)).await.unwrap();
    let mut large = batch(3);
    large.writes = vec![WriteOp::Put {
        key: k.clone(),
        value: vec![7; 8192].into(),
    }];
    step(&m, 5, Action::Batch(large)).await.unwrap();
    let v = m.view();
    assert_eq!(
        v.small_point(&absent, 103).await.unwrap(),
        Some(PointVersion::Missing)
    );
    assert_eq!(
        v.small_point(&k, 101).await.unwrap().unwrap().row(),
        Some((101, "1".into()))
    );
    let deleted = v.small_point(&k, 102).await.unwrap().unwrap();
    assert_eq!(deleted.version(), Some(102));
    assert_eq!(deleted.row(), None);
    assert_eq!(v.small_point(&k, 103).await.unwrap(), None);
    assert!(v.small_point(&k, 104).await.is_err());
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
    let k = tk(1, b"key");
    step(&m, 3, Action::Batch(batch(1))).await.unwrap();
    let view = m.view();
    assert_eq!(view.get_raw(&k, 101).await.unwrap().unwrap(), "1");
    step(&m, 4, Action::Freeze { through: 1 }).await.unwrap();
    let upload = m.plan_flush().await.unwrap().unwrap();
    upload.upload().await.unwrap();
    upload.upload().await.unwrap();
    let file = upload.plan.files[0].1.clone();
    step(&m, 5, Action::Batch(batch(2))).await.unwrap();
    assert!(view.get_raw(&k, 102).await.is_err());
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
            follower.view().get_raw(&k, ts).await.unwrap().unwrap(),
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
    assert_eq!(view.get_raw(&tk(1, b"key"), 101).await.unwrap().unwrap(), "1");
}

#[tokio::test]
async fn close_allows_only_proven_orphans_and_late_replay_requires_a_full_cut() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Prepared, Protocol, Step, Verdict};
    let s = spec(Mode::Strict);
    let m = machine(
        &s,
        Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap(),
    )
    .await;
    init(&s, &m).await;
    let at = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: at })
        .await
        .unwrap();
    let groups: BTreeMap<_, _> = s.groups().skip(1).map(|g| (g.id, g.uuid)).collect();
    let plan = Plan {
        id: Uuid::new_v4(),
        tenant: 1,
        start: 100,
        instance: Uuid::new_v4(),
        round: 1,
        schema: 1,
        tables: vec![1],
        guard: ClockGuard {
            identity: m.identity,
            revision: 1,
            exclusive: 5000,
        },
        protocol: Protocol::Two,
        primary: m.group.id,
        participants: groups
            .iter()
            .map(|(&id, &uuid)| (id, Participant::new(uuid, 1, &batch(1).writes).unwrap()))
            .collect(),
        created_ms: 0,
        resolve_after_ms: 60_000,
        key_baselines: BTreeMap::new(),
    };
    let veto = |prepared| Step::Decide {
        plan: plan.clone(),
        commit: None,
        prepared,
    };
    m.validate_transaction(&mut veto(BTreeMap::new()))
        .await
        .unwrap();
    let secondary = *groups.keys().find(|&&g| g != plan.primary).unwrap();
    let receipt = Prepared {
        id: plan.id,
        plan: plan.digest().unwrap(),
        min_commit: 101,
        applied: Applied {
            identity: m.identity,
            position: Position {
                group: groups[&secondary],
                index: 6,
                term: 1,
            },
            digest: plan.participants[&secondary].digest,
            round: 1,
        },
    };
    let cut = crate::backup::Cut {
        identity: m.identity,
        at,
        round: 1,
        timestamp: 200,
        layout: 1,
        schema: 1,
        groups,
    };
    step(&m, 4, Action::Close(cut.clone())).await.unwrap();
    assert!(
        m.validate_transaction(&mut veto(BTreeMap::new()))
            .await
            .is_err()
    );
    let mut forged = receipt.clone();
    forged.applied.round += 1;
    assert!(
        m.validate_transaction(&mut veto(BTreeMap::from([(secondary, forged)])))
            .await
            .is_err()
    );
    let witnessed = || veto(BTreeMap::from([(secondary, receipt.clone())]));
    m.validate_transaction(&mut witnessed()).await.unwrap();
    step(&m, 5, Action::Seal(cut)).await.unwrap();
    assert!(m.validate_transaction(&mut witnessed()).await.is_err());
    // A previously accepted Resolve may remain in a replicated suffix. It
    // must replay deterministically, but never stall a new-round delta.
    let mut old = plan.clone();
    old.primary = secondary;
    let delayed = Step::Resolve(Verdict {
        commit: None,
        prepared: BTreeMap::new(),
        applied: Applied {
            digest: old.digest().unwrap(),
            ..receipt.applied.clone()
        },
        plan: old,
    });
    assert!(m.validate_transaction(&mut delayed.clone()).await.is_err());
    step(&m, 6, Action::Transaction(Box::new(delayed)))
        .await
        .unwrap();
    let window = m.strict_window(5, 2).unwrap();
    assert!(window.is_empty() && window.needs_cut);
}

use crate::compaction::CompactionIoLimiter;

#[tokio::test]
async fn compaction_preserves_all_versions_concurrent_flush_and_cold_restore() {
    let s = spec(Mode::Balanced);
    let dir = tempfile::tempdir().unwrap();
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::LocalFs {
        root: dir.path().to_str().unwrap().into(),
    })
    .unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let mut index = 2;
    let limit = CompactionIoLimiter::new(0);
    let mut plan = None;
    let mut pinned = Vec::new();
    let mut held_view = None;
    let mut retired = None;
    let k = tk(1, b"key");
    for n in 1..=8 {
        let mut b = batch(n);
        if n == 3 || n == 7 {
            b.writes = vec![WriteOp::Delete {
                key: k.clone(),
            }];
        }
        index += 1;
        step(&m, index, Action::Batch(b)).await.unwrap();
        index += 1;
        step(&m, index, Action::Freeze { through: n })
            .await
            .unwrap();
        let flush = m.plan_flush().await.unwrap().unwrap();
        flush.upload().await.unwrap();
        if n == 1 {
            retired = Some(flush.plan.files[0].1.clone());
        }
        index += 1;
        step(&m, index, Action::Install(flush.plan)).await.unwrap();
        if n == 4 || n == 8 {
            assert!(m.needs_compaction());
            let deny = m
                .plan_compaction(&limit, &|| false, |_, _| async { Err(E::WriterFenced) })
                .await;
            assert!(deny.is_err());
            let reserved = std::sync::Mutex::new(Vec::new());
            let candidate = m
                .plan_compaction(&limit, &|| false, |token, v| {
                    assert!(!token.is_nil());
                    reserved.lock().unwrap().push(v);
                    std::future::ready(Ok(()))
                })
                .await
                .unwrap()
                .unwrap();
            let Action::Compact(candidate) = candidate else {
                panic!("no GC barrier was committed")
            };
            pinned.extend(reserved.into_inner().unwrap());
            assert!(candidate.files.iter().all(|(_, v)| pinned.contains(v)));
            if n == 4 {
                held_view = Some(m.view());
            }
            plan = Some(candidate);
        }
        if n == 5 || n == 8 {
            let p = plan.take().unwrap();
            let mut bad = p.clone();
            bad.files[0].0.entry_count += 1;
            index += 1;
            assert!(step(&m, index, Action::Compact(bad)).await.is_err());
            let before = m.cursor();
            index += 1;
            let installed = index;
            step(&m, index, Action::Compact(p.clone())).await.unwrap();
            assert_eq!(m.manifest().last_flushed_wal_seq, n);
            assert_eq!(m.cursor().lsn, before.lsn);
            assert_eq!(m.cursor().visible_ts, before.visible_ts);
            assert_eq!(m.manifest().l0_ssts.len(), usize::from(n == 5));
            assert_eq!(m.manifest().levels.len(), if n == 5 { 1 } else { 2 });
            index += 1;
            assert!(step(&m, index, Action::Compact(p)).await.is_err());
            if n == 5 {
                index += 1;
                let ResultData::Retired(proof) =
                    step(&m, index, Action::Retire(retired.take().unwrap()))
                        .await
                        .unwrap()
                else {
                    panic!()
                };
                assert_eq!(proof.index, installed);
            }
        }
    }
    let view = held_view.unwrap();
    assert_eq!(view.get_raw(&k, 104).await.unwrap().unwrap(), "4");
    assert!(view.get_raw(&k, 103).await.unwrap().is_none());
    index += 1;
    step(&m, index, protect(&m, index - 1)).await.unwrap();
    let at = pos(&m, index);
    let image = m.checkpoint(at).await.unwrap().unwrap();
    let cold = machine(&s, store).await;
    cold.restore(at, &image).await.unwrap();
    for n in 1..=8 {
        let expected = if n == 3 || n == 7 {
            None
        } else {
            Some(B::from(n.to_string()))
        };
        assert_eq!(
            cold.view().get_raw(&k, 100 + n).await.unwrap(),
            expected
        );
    }
    assert!(cold.retired_bytes() > 0);
    assert_eq!(cold.objects().len(), 1);
    cold.verify_files().await.unwrap();
}

#[tokio::test]
async fn collection_keeps_boundary_tombstone_and_pinned_values_after_replay() {
    use gate::{Barrier, Decision, Operation};
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let mut i = 2;
    let limit = CompactionIoLimiter::new(0);
    let k = tk(1, b"key");
    let k_last = tk(1, b"last");
    for n in 1..=4 {
        let mut b = batch(n);
        if n == 3 {
            b.writes = vec![WriteOp::Delete {
                key: k.clone(),
            }];
        }
        // Keep another key with no write in the suffix. Discarding all
        // versions at or below the cutoff would lose this row entirely.
        if n < 4 {
            b.writes.push(WriteOp::Put {
                key: k_last.clone(),
                value: B::from(n.to_string()),
            });
        }
        i += 1;
        step(&m, i, Action::Batch(b)).await.unwrap();
        i += 1;
        step(&m, i, Action::Freeze { through: n }).await.unwrap();
        let f = m.plan_flush().await.unwrap().unwrap();
        f.upload().await.unwrap();
        i += 1;
        step(&m, i, Action::Install(f.plan)).await.unwrap();
    }
    let barrier = Barrier {
        job: Uuid::new_v4(),
        begin: Position {
            group: m.meta,
            term: 6,
            index: 50,
        },
        operation: Operation::Garbage { through: 103 },
    };
    i += 1;
    step(&m, i, Action::Fence(barrier.clone(), None))
        .await
        .unwrap();
    let pin = |_, _| std::future::ready(Ok(()));
    assert!(matches!(
        m.plan_compaction(&limit, &|| false, pin).await.unwrap(),
        Some(Action::Compact(_))
    ));
    let decision = Decision {
        at: Position {
            group: m.meta,
            term: 6,
            index: 51,
        },
        commit: true,
    };
    i += 1;
    step(&m, i, Action::Fence(barrier, Some(decision)))
        .await
        .unwrap();
    let action = m
        .plan_compaction(&limit, &|| false, pin)
        .await
        .unwrap()
        .unwrap();
    let Action::CompactHistory(plan, _) = &action else {
        panic!("no obsolete versions removed")
    };
    assert_eq!(plan.files.iter().map(|f| f.0.entry_count).sum::<u64>(), 3);
    i += 1;
    step(&m, i, action).await.unwrap();
    assert_eq!(m.manifest().min_retained_gc_ts, 103);
    i += 1;
    step(&m, i, protect(&m, i - 1)).await.unwrap();
    let at = pos(&m, i);
    let image = m.checkpoint(at).await.unwrap().unwrap();
    let cold = machine(&s, store).await;
    cold.restore(at, &image).await.unwrap();
    for db in [&m, &cold] {
        let v = db.view();
        assert!(v.get_raw(&k, 102).await.is_err());
        assert_eq!(v.get_raw(&k, 103).await.unwrap(), None);
        assert_eq!(
            v.get_latest_commit_ts(&k, 103).await.unwrap(),
            Some(103)
        );
        assert_eq!(v.get_raw(&k, 104).await.unwrap().unwrap(), "4");
        assert_eq!(v.get_raw(&k_last, 104).await.unwrap().unwrap(), "3");
    }
}

#[tokio::test]
async fn wave_applies_atomically_and_balanced_supports_incremental_strict_window() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: act_at })
        .await
        .unwrap();
    let mut steps = Vec::new();
    for i in 0..4u64 {
        let key = tk(1, format!("wave_k{i}").as_bytes());
        let val = B::from(format!("wave_v{i}"));
        let writes = vec![WriteOp::Put {
            key,
            value: val,
        }];
        let plan = Plan {
            id: Uuid::new_v4(),
            tenant: 1,
            start: 100 + i * 2,
            instance: Uuid::new_v4(),
            round: 1,
            schema: 1,
            tables: vec![1],
            guard: ClockGuard {
                identity: m.identity,
                revision: 1,
                exclusive: 5000,
            },
            protocol: Protocol::One,
            primary: m.group.id,
            participants: BTreeMap::from([(
                m.group.id,
                Participant::new(m.group.uuid, 1, &writes).unwrap(),
            )]),
            created_ms: 0,
            resolve_after_ms: 60_000,
            key_baselines: BTreeMap::new(),
        };
        steps.push(Step::Start {
            plan,
            writes,
            expected_lsn: i,
            min_commit: 201 + i * 2,
        });
    }
    let ResultData::Wave(results) = step(&m, 4, Action::Wave(steps)).await.unwrap() else {
        panic!("expected Wave result")
    };
    assert_eq!(results.len(), 4);
    let mut commits = Vec::new();
    for r in results {
        let st = r.unwrap();
        let ts = st.verdict().unwrap().commit.unwrap();
        commits.push(ts);
    }
    // Verify incremental strict_window works in Balanced mode without sealing.
    let window = m.strict_window(3, 1).unwrap();
    assert!(!window.is_empty());
    assert!(!window.needs_cut);
    m.strict_target(3, 1, pos(&m, 4), m.cursor().lsn).unwrap();
    // Verify checkpoint + cold restore preserves all 4 keys applied in one Raft entry.
    step(&m, 5, protect(&m, 4)).await.unwrap();
    let at = pos(&m, 4);
    let image = m.checkpoint(at).await.unwrap().unwrap();
    let cold = machine(&s, store).await;
    cold.restore(at, &image).await.unwrap();
    for db in [&m, &cold] {
        let v = db.view();
        for (i, &ts) in commits.iter().enumerate() {
            let k = tk(1, format!("wave_k{i}").as_bytes());
            let expected = format!("wave_v{i}");
            assert_eq!(
                v.get_raw(&k, ts).await.unwrap().unwrap(),
                expected.as_bytes()
            );
            assert!(v.get_raw(&k, ts - 1).await.unwrap().is_none());
        }
    }
}

#[tokio::test]
async fn odd_start_ts_rejected_and_corrupt_bincode_command_bounded() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store).await;
    init(&s, &m).await;
    let act_at = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: act_at })
        .await
        .unwrap();
    // 1. Odd start_ts in Plan::verify must be rejected with WriterFenced.
    let writes = vec![WriteOp::Put {
        key: tk(1, b"k"),
        value: B::from_static(b"v"),
    }];
    let bad_plan = Plan {
        id: Uuid::new_v4(),
        tenant: 1,
        start: 101, // odd!
        instance: Uuid::new_v4(),
        round: 1,
        schema: 1,
        tables: vec![1],
        guard: ClockGuard {
            identity: m.identity,
            revision: 1,
            exclusive: 5000,
        },
        protocol: Protocol::One,
        primary: m.group.id,
        participants: BTreeMap::from([(
            m.group.id,
            Participant::new(m.group.uuid, 1, &writes).unwrap(),
        )]),
        created_ms: 0,
        resolve_after_ms: 60_000,
        key_baselines: BTreeMap::new(),
    };
    let err = step(
        &m,
        4,
        Action::Wave(vec![Step::Start {
            plan: bad_plan,
            writes,
            expected_lsn: 0,
            min_commit: 201,
        }]),
    )
    .await;
    assert!(
        matches!(err, Ok(ResultData::Wave(ref v)) if matches!(v.as_slice(), [Err(E::WriterFenced)])),
        "odd start_ts must fail with WriterFenced, got {err:?}"
    );
    // 2. Crafted short Raft command with huge u64 length prefix must return Corruption (never OOM).
    let mut bomb = Vec::new();
    bomb.extend_from_slice(&0u32.to_le_bytes()); // version / enum variant
    bomb.extend_from_slice(&0xFFFF_FFFF_FFFF_FFFFu64.to_le_bytes());
    let dec_err = m.apply(pos(&m, 5), &bomb).await;
    assert!(matches!(dec_err, Err(E::Corruption(_))), "corrupt command must return Corruption, got {dec_err:?}");
    // 3. Deterministic retired map pruning on expose() caps state.retired to <= 4096.
    {
        let mut g = m.active.write();
        for i in 0..4200u64 {
            let p = format!("{}sst/ret_{i:06}.sst", m.prefix());
            g.state.retired.insert(
                p.clone(),
                (
                    ObjectVersion {
                        owner: m.group.uuid,
                        path: p,
                        bytes: 128,
                        digest: [1; 32],
                    },
                    pos(&m, 2),
                ),
            );
        }
    }
    step(&m, 5, protect(&m, 4)).await.unwrap();
    assert!(m.active.read().state.retired.len() <= 4096, "retired map must be pruned on expose");
}

#[tokio::test]
async fn a1_a2_transactions_pruned_in_round_and_on_seal_with_deferred_checkpoint() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    // Apply 4100 Protocol::One steps in round 1 (in batches of 500 -> 9 Wave calls)
    // to exceed KEEP_RECENT (4096) and verify in-round pruning on expose().
    let mut idx = 3u64;
    let mut lsn_seq = 0u64;
    let mut last_ts = 0u64;
    let total = 4100u64;
    for chunk_start in (0..total).step_by(500) {
        let chunk_end = (chunk_start + 500).min(total);
        let mut wave = Vec::with_capacity((chunk_end - chunk_start) as usize);
        for i in chunk_start..chunk_end {
            let writes = vec![WriteOp::Put {
                key: tk(1, format!("a1_k{}", i % 16).as_bytes()),
                value: B::from(format!("a1_v{i}")),
            }];
            let plan = Plan {
                id: Uuid::new_v4(),
                tenant: 1,
                start: 100 + i * 2,
                instance: Uuid::new_v4(),
                round: 1,
                schema: 1,
                tables: vec![1],
                guard: ClockGuard { identity: m.identity, revision: 1, exclusive: 100_000 },
                protocol: Protocol::One,
                primary: m.group.id,
                participants: BTreeMap::from([(m.group.id, Participant::new(m.group.uuid, 1, &writes).unwrap())]),
                created_ms: 0,
                resolve_after_ms: 60_000,
                key_baselines: BTreeMap::new(),
            };
            wave.push(Step::Start {
                plan,
                writes,
                expected_lsn: lsn_seq,
                min_commit: 20_001 + i * 2,
            });
            lsn_seq += 1;
        }
        idx += 1;
        let ResultData::Wave(rs) = step(&m, idx, Action::Wave(wave)).await.unwrap() else {
            panic!("expected Wave")
        };
        last_ts = rs.last().unwrap().as_ref().unwrap().verdict().unwrap().commit.unwrap();
    }
    assert_eq!(m.active.read().state.transactions.record_count(), total as usize);
    // Exposing through idx must prune completed Protocol::One records down to KEEP_RECENT (4096) INSIDE round 1!
    let protect_through = idx;
    idx += 1;
    step(&m, idx, protect(&m, protect_through)).await.unwrap();
    assert_eq!(
        m.active.read().state.transactions.record_count(),
        4096,
        "A1: completed Protocol::One records must be pruned to KEEP_RECENT on expose() within the active round"
    );
    // Checkpoint when idle uses deferred ActiveCapture and cold-restores latest committed keys.
    let at = pos(&m, protect_through);
    let image = m.checkpoint(at).await.unwrap().unwrap();
    let cold = machine(&s, store).await;
    cold.restore(at, &image).await.unwrap();
    let v = cold.view();
    for i in (total - 16)..total {
        let k = tk(1, format!("a1_k{}", i % 16).as_bytes());
        let expected = format!("a1_v{i}");
        assert_eq!(v.get_raw(&k, last_ts).await.unwrap().unwrap(), expected.as_bytes());
    }
}

#[tokio::test]
async fn lease_point_view_and_async_1rtt_safety_invariants() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Status, Step};
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard { identity: s.identity, revision: 1, exclusive: 100_000 };
    step(&m, 5, Action::ReadFloor { proof: clock, observed: 50_000 }).await.unwrap();
    let inst = Uuid::new_v4();
    let g3_uuid = s.groups().nth(2).unwrap().uuid;

    let k0 = tk(1, b"k0");
    let k1 = tk(1, b"k1");
    let k2 = tk(1, b"k2");
    let k9 = tk(1, b"k9");
    let k_other = tk(1, b"k_other");

    // Commit an initial 1PC row at ts = 101 so visible_ts = 101.
    let init_writes = vec![WriteOp::Put { key: k1.clone(), value: B::from_static(b"v1") }];
    let p_init = Plan {
        id: Uuid::new_v4(), tenant: 1, start: 100, instance: inst, round: 1, schema: 1,
        tables: vec![], guard: clock, protocol: Protocol::One, primary: m.group.id,
        participants: BTreeMap::from([(m.group.id, Participant::new(m.group.uuid, 1, &init_writes).unwrap())]),
        created_ms: 0, resolve_after_ms: 60_000, key_baselines: BTreeMap::new(),
    };
    step(&m, 6, Action::Transaction(Box::new(Step::Start {
        plan: p_init, writes: init_writes, expected_lsn: 0, min_commit: 101,
    }))).await.unwrap();

    // Clean lease point view succeeds at visible_ts = 101.
    let (rts, view) = m.try_lease_point_view(6, inst, 1, 0, &k1).expect("clean lease view");
    assert_eq!(rts, 101);
    assert_eq!(view.get_raw(&k1, rts).await.unwrap().unwrap(), b"v1".as_slice());

    // Stale schema or min_ts > visible_ts or lagged applied_index must cleanly miss (fall back to TSO).
    assert!(m.try_lease_point_view(6, inst, 2, 0, &k1).is_none());
    assert!(m.try_lease_point_view(6, inst, 1, 200, &k1).is_none());
    assert!(m.try_lease_point_view(5, inst, 1, 0, &k1).is_none());

    // Prepare a Protocol::AsyncOneRtt cross-shard tx touching k1 with min_commit = 201 > visible_ts (101).
    let w_p = vec![WriteOp::Put { key: k1.clone(), value: B::from_static(b"v2") }];
    let w_s = vec![WriteOp::Put { key: k2.clone(), value: B::from_static(b"v2") }];
    let p_async = Plan {
        id: Uuid::new_v4(), tenant: 1, start: 150, instance: inst, round: 1, schema: 1,
        tables: vec![], guard: clock, protocol: Protocol::AsyncOneRtt, primary: m.group.id,
        participants: BTreeMap::from([
            (m.group.id, Participant::new(m.group.uuid, 1, &w_p).unwrap()),
            (3, Participant::new(g3_uuid, 1, &w_s).unwrap()),
        ]),
        created_ms: 0, resolve_after_ms: 60_000, key_baselines: BTreeMap::new(),
    };
    let ResultData::Transaction(st) = step(&m, 7, Action::Transaction(Box::new(Step::Start {
        plan: p_async.clone(), writes: w_p, expected_lsn: 1, min_commit: 201,
    }))).await.unwrap() else { panic!("expected prepared") };
    assert!(matches!(*st, Status::Prepared(_, _)));
    // BUG-C1: `audit_archive` MUST reject unsettled `Protocol::AsyncOneRtt` prepared records
    // rather than silently classifying them as abandoned Strict prepares.
    let Status::Prepared(_, receipt) = *st else { unreachable!() };
    let open = crate::engine::native::strict::Open::from([(
        (m.group.id, p_async.id),
        crate::engine::native::strict::Prewrite {
            primary: p_async.primary,
            receipt,
            async_1rtt: true,
        },
    )]);
    let groups_map = BTreeMap::from([(m.group.id, m.clone())]);
    assert!(
        crate::engine::native::transaction::audit_archive(&groups_map, Some(&open)).is_err(),
        "BUG-C1: audit_archive must never accept unsettled AsyncOneRtt prepares as abandoned Strict prepares"
    );

    // Unconditionally reject locked key k1 even though min_commit (201) > visible_ts (101),
    // while disjoint unlocked key k_other still succeeds lock-free!
    assert!(m.try_lease_point_view(7, inst, 1, 0, &k1).is_none());
    assert!(m.try_lease_point_view(7, inst, 1, 0, &k_other).is_some());

    // Batch lease point view acquires lock once and masks out locked / stale-min_ts items cleanly.
    let batch_items = vec![
        (0, k1.clone()),
        (0, k_other.clone()),
        (200, k_other.clone()),
    ];
    let (brts, _bview, bmask) = m
        .try_lease_point_views(7, inst, 1, &batch_items)
        .expect("batch lease point view");
    assert_eq!(brts, 101);
    assert_eq!(bmask, vec![false, true, false]);

    // Lease range view rejects any range overlapping locked key k1, and allows disjoint ranges
    // (including [k0, k1) whose exclusive upper bound excludes k1).
    assert!(m.try_lease_range_view(7, inst, 1, 0, &k0, &k9).is_none());
    assert!(m.try_lease_range_view(7, inst, 1, 0, &k1, &k2).is_none());
    assert!(m.try_lease_range_view(7, inst, 1, 0, &k0, &k1).is_some());
    assert!(m.try_lease_range_view(7, inst, 1, 0, &k2, &k9).is_some());
    assert!(m.try_lease_range_view(7, inst, 2, 0, &k2, &k9).is_none());
    assert!(m.try_lease_range_view(7, inst, 1, 200, &k2, &k9).is_none());

    // Strict mode MUST reject Protocol::AsyncOneRtt, try_lease_point_view, try_lease_point_views, and try_lease_range_view.
    let s_strict = spec(Mode::Strict);
    let ms = machine(&s_strict, store).await;
    init(&s_strict, &ms).await;
    let act_s = Position { group: ms.meta, index: 4, term: 1 };
    step(&ms, 3, Action::Activate { decision: act_s }).await.unwrap();
    step(&ms, 4, protect(&ms, 3)).await.unwrap();
    assert!(ms.try_lease_point_view(4, inst, 1, 0, &k1).is_none());
    assert!(ms.try_lease_point_views(4, inst, 1, &batch_items).is_none());
    assert!(ms.try_lease_range_view(4, inst, 1, 0, &k0, &k9).is_none());
    let w_p2 = vec![WriteOp::Put { key: k1.clone(), value: B::from_static(b"v2") }];
    assert!(step(&ms, 5, Action::Transaction(Box::new(Step::Start {
        plan: p_async, writes: w_p2, expected_lsn: 0, min_commit: 201,
    }))).await.is_err());
}

#[tokio::test]
async fn fast_wave_applies_atomically_folds_hot_keys_and_survives_checkpoint() {
    use simpledb_common::codec;
    use simpledb_common::native::ClockGuard;
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard { identity: s.identity, revision: 1, exclusive: 100_000 };
    step(&m, 5, Action::ReadFloor { proof: clock, observed: 50_000 }).await.unwrap();
    let inst = Uuid::new_v4();

    let rk_hot = codec::encode_row_key_from_pk_bytes(1, 7, b"hot");
    let rk_other = codec::encode_row_key_from_pk_bytes(1, 7, b"other");
    let rck1 = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 1u128)));
    let rck2 = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 2u128)));
    let rck3 = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 3u128)));
    let rval = codec::encode_idem_value(u64::MAX, b"OK");

    let rck2_folded = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 22u128)));
    let entries = vec![
        FastWaveEntry {
            tenant: 1,
            instance: inst,
            commit_ts: 101,
            row_key: Some(rk_hot.clone()),
            row_val: Some(B::from_static(b"v1")),
            receipt_key: rck1.clone(),
            receipt_val: rval.clone(),
            extra_receipts: Vec::new(),
        },
        FastWaveEntry {
            tenant: 1,
            instance: inst,
            commit_ts: 103,
            row_key: Some(rk_hot.clone()),
            row_val: Some(B::from_static(b"v2")),
            receipt_key: rck2.clone(),
            receipt_val: rval.clone(),
            extra_receipts: vec![(rck2_folded.clone(), rval.clone())],
        },
        FastWaveEntry {
            tenant: 1,
            instance: inst,
            commit_ts: 105,
            row_key: Some(rk_other.clone()),
            row_val: Some(B::from_static(b"other_v1")),
            receipt_key: rck3.clone(),
            receipt_val: rval.clone(),
            extra_receipts: Vec::new(),
        },
    ];
    let ResultData::FastWave(n) = step(
        &m,
        6,
        Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 0,
            created_ms: 1234,
            entries,
        },
    )
    .await
    .unwrap() else {
        panic!("expected ResultData::FastWave");
    };
    assert_eq!(n, 3);
    let cur = m.cursor();
    assert_eq!(cur.lsn, 3);
    assert_eq!(cur.visible_lsn, 3);
    assert_eq!(cur.timestamp, 105);
    assert_eq!(cur.visible_ts, 105);
    // Zero bloated 1PC Status::Final records added to transactions.records!
    assert_eq!(m.active.read().state.transactions.record_count(), 0);
    // Both historical and latest folded versions + receipts are visible.
    let v = m.view();
    assert_eq!(v.get_raw(&rk_hot, 101).await.unwrap().unwrap(), b"v1".as_slice());
    assert_eq!(v.get_raw(&rk_hot, 105).await.unwrap().unwrap(), b"v2".as_slice());
    assert_eq!(v.get_raw(&rk_other, 105).await.unwrap().unwrap(), b"other_v1".as_slice());
    assert_eq!(v.get_raw(&rck1, 105).await.unwrap().unwrap(), rval);
    assert_eq!(v.get_raw(&rck2, 105).await.unwrap().unwrap(), rval);
    assert_eq!(v.get_raw(&rck2_folded, 101).await.unwrap(), None);
    assert_eq!(v.get_raw(&rck2_folded, 103).await.unwrap().unwrap(), rval);
    assert_eq!(v.get_raw(&rck3, 105).await.unwrap().unwrap(), rval);

    // Wrong expected_lsn is fenced cleanly without mutating state.
    let err = step(
        &m,
        7,
        Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 2,
            created_ms: 1235,
            entries: vec![FastWaveEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 107,
                row_key: None,
                row_val: None,
                receipt_key: rck1.clone(),
                receipt_val: rval.clone(),
                extra_receipts: Vec::new(),
            }],
        },
    )
    .await;
    assert!(err.is_err());
    assert_eq!(m.cursor().lsn, 3);

    // FastBatch applies multiple rows + colocated index entries atomically under a single commit_ts + LSN.
    let rk_b1 = codec::encode_row_key_from_pk_bytes(1, 7, b"b1");
    let rk_b2 = codec::encode_row_key_from_pk_bytes(1, 7, b"b2");
    let ik_b1 = codec::encode_index_key_ordered(1, 7, 1, &[simpledb_common::Datum::Int64(42)], &[], Some(b"b1"));
    let rck_b = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 4u128)));
    let ResultData::FastWave(bn) = step(
        &m,
        7,
        Action::FastBatch {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 3,
            created_ms: 1236,
            tenant: 1,
            instance: inst,
            commit_ts: 109,
            rows: vec![
                (rk_b1.clone(), B::from_static(b"bv1")),
                (rk_b2.clone(), B::from_static(b"bv2")),
            ],
            extra_writes: vec![(ik_b1.clone(), B::new())],
            receipt_key: rck_b.clone(),
            receipt_val: rval.clone(),
        },
    )
    .await
    .unwrap() else {
        panic!("expected ResultData::FastWave(1)");
    };
    assert_eq!(bn, 1);
    assert_eq!(m.cursor().lsn, 4);
    assert_eq!(m.cursor().timestamp, 109);
    assert_eq!(m.active.read().state.transactions.record_count(), 0);

    // Protect + checkpoint + cold restore preserves FastWave & FastBatch rows & receipts.
    step(&m, 8, protect(&m, 7)).await.unwrap();
    let at = pos(&m, 7);
    let image = m.checkpoint(at).await.unwrap().unwrap();
    let cold = machine(&s, store).await;
    cold.restore(at, &image).await.unwrap();
    assert_eq!(cold.cursor().lsn, 4);
    let cv = cold.view();
    assert_eq!(cv.get_raw(&rk_hot, 109).await.unwrap().unwrap(), b"v2".as_slice());
    assert_eq!(cv.get_raw(&rk_b1, 109).await.unwrap().unwrap(), b"bv1".as_slice());
    assert_eq!(cv.get_raw(&rk_b2, 109).await.unwrap().unwrap(), b"bv2".as_slice());
    assert_eq!(cv.get_raw(&rck3, 109).await.unwrap().unwrap(), rval);
    assert_eq!(cv.get_raw(&rck_b, 109).await.unwrap().unwrap(), rval);

    // FastBatchWave packs multiple batches (including zero-receipt batches) into 1 Raft entry.
    let rk_w1 = codec::encode_row_key_from_pk_bytes(1, 7, b"w1");
    let rk_w2 = codec::encode_row_key_from_pk_bytes(1, 7, b"w2");
    assert!(!m.any_live_row_exists(&[rk_w1.as_ref(), rk_w2.as_ref()], 109).await.unwrap());
    assert!(m.any_live_row_exists(&[rk_w1.as_ref(), rk_b1.as_ref()], 109).await.unwrap());
    let ResultData::FastWave(wn) = step(
        &m,
        9,
        Action::FastBatchWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 4,
            created_ms: 1237,
            batches: vec![
                FastBatchEntry {
                    tenant: 1,
                    instance: inst,
                    commit_ts: 111,
                    rows: vec![(rk_w1.clone(), B::from_static(b"wv1"))],
                    extra_writes: Vec::new(),
                    receipt_key: B::new(),
                    receipt_val: B::new(),
                },
                FastBatchEntry {
                    tenant: 1,
                    instance: inst,
                    commit_ts: 113,
                    rows: vec![(rk_w2.clone(), B::from_static(b"wv2"))],
                    extra_writes: Vec::new(),
                    receipt_key: B::new(),
                    receipt_val: B::new(),
                },
            ],
        },
    )
    .await
    .unwrap() else {
        panic!("expected ResultData::FastWave(2)");
    };
    assert_eq!(wn, 2);
    assert_eq!(m.cursor().lsn, 6);
    assert_eq!(m.cursor().timestamp, 113);
    assert!(m.any_live_row_exists(&[rk_w1.as_ref()], 113).await.unwrap());
    assert!(m.any_live_row_exists(&[rk_w2.as_ref()], 113).await.unwrap());
}

#[tokio::test]
async fn strict_journal_overflow_forces_cut_and_rejects_target_past_overflow() {
    use simpledb_common::native::ClockGuard;
    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard { identity: s.identity, revision: 1, exclusive: 10_000_000 };
    step(&m, 5, Action::ReadFloor { proof: clock, observed: 50_000 }).await.unwrap();

    // Populate the strict journal directly up to the exact overflow boundary (65,535 marks)
    // and then apply real business commands across the overflow boundary in Balanced mode.
    {
        let mut a = m.active.write();
        for idx in 10u64..(10 + 65_535) {
            a.state.strict.local(pos(&m, idx), 0);
        }
        a.state.cursor.last_changed = 10 + 65_534;
        a.state.cursor.last_business = 10 + 65_534;
    }
    let ov_idx = 10 + 65_535;
    let inst = Uuid::new_v4();
    let batch_entry = |ts: u64, key: &'static [u8]| FastWaveEntry {
        tenant: 1,
        instance: inst,
        commit_ts: ts,
        row_key: Some(tk(1, key)),
        row_val: Some(B::from_static(b"val")),
        receipt_key: B::new(),
        receipt_val: B::new(),
        extra_receipts: Vec::new(),
    };
    // Index `ov_idx` writes a real Balanced FastWave and trips the sticky Event::Overflow marker.
    step(
        &m,
        ov_idx,
        Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 0,
            created_ms: 1000,
            entries: vec![batch_entry(100_001, b"k_ov1")],
        },
    )
    .await
    .unwrap();
    // Index `ov_idx + 1` arrives after overflow.
    step(
        &m,
        ov_idx + 1,
        Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 1,
            created_ms: 1001,
            entries: vec![batch_entry(100_003, b"k_ov2")],
        },
    )
    .await
    .unwrap();

    // strict_window MUST demand a full cut with empty marks, and strict_target MUST reject
    // any end >= ov_idx while still validating an already-selected prefix strictly before ov_idx.
    let w = m.strict_window(3, 1).unwrap();
    assert!(w.is_empty() && w.needs_cut);
    assert!(m.strict_target(3, 1, pos(&m, 100), 0).is_ok());
    assert!(m.strict_target(3, 1, pos(&m, ov_idx), 1).is_err());
    assert!(m.strict_target(3, 1, pos(&m, ov_idx + 1), 2).is_err());

    // Partial Protect(through = 20_000) frees 20k entries from the journal, yet sticky overflow
    // MUST remain active so subsequent writes cannot form a silent hole.
    step(&m, ov_idx + 2, protect(&m, 20_000)).await.unwrap();
    step(
        &m,
        ov_idx + 3,
        Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 2,
            created_ms: 1002,
            entries: vec![batch_entry(100_005, b"k_ov3")],
        },
    )
    .await
    .unwrap();
    let w_after_partial = m.strict_window(20_000, 1).unwrap();
    assert!(
        w_after_partial.is_empty() && w_after_partial.needs_cut,
        "partial Protect must never clear sticky journal overflow"
    );
    assert!(m.strict_target(20_000, 1, pos(&m, ov_idx + 3), 3).is_err());

    // Full fenced cut (Close -> Seal -> Protect past all dropped indices) clears overflow cleanly.
    let cut = crate::backup::Cut {
        identity: s.identity,
        at: Position { group: m.meta, index: 10, term: 1 },
        round: 1,
        timestamp: 200_000,
        layout: 1,
        schema: 1,
        groups: BTreeMap::from([(m.group.id, m.group.uuid)]),
    };
    step(&m, ov_idx + 4, Action::Close(cut.clone())).await.unwrap();
    step(&m, ov_idx + 5, Action::Seal(cut)).await.unwrap();
    step(&m, ov_idx + 6, protect(&m, ov_idx + 5)).await.unwrap();
    step(
        &m,
        ov_idx + 7,
        Action::FastWave {
            round: 2,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 3,
            created_ms: 1003,
            entries: vec![batch_entry(200_001, b"k_r2")],
        },
    )
    .await
    .unwrap();
    let w_r2 = m.strict_window(ov_idx + 5, 2).unwrap();
    assert_eq!(w_r2.len(), 1);
    assert!(!w_r2.needs_cut);
}

#[tokio::test]
async fn cross_node_rc_and_rr_for_update_key_baselines_validation() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};

    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store).await;
    init(&s, &m).await;
    let decision = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision }).await.unwrap();
    let clock = ClockGuard {
        identity: m.identity,
        revision: 1,
        exclusive: 50_000,
    };
    let inst = Uuid::new_v4();
    let k1 = tk(1, b"row_k1");
    let k2 = tk(1, b"row_k2");

    // Helper to build a single-shard Step::Start with optional per-key baselines.
    let make_step = |start: u64, writes: Vec<WriteOp>, key_baselines: BTreeMap<B, u64>| {
        let plan = Plan {
            id: Uuid::new_v4(),
            tenant: 1,
            start,
            instance: inst,
            round: 1,
            schema: 1,
            tables: vec![1],
            guard: clock,
            protocol: Protocol::One,
            primary: m.group.id,
            participants: BTreeMap::from([(
                m.group.id,
                Participant::new(m.group.uuid, 1, &writes).unwrap(),
            )]),
            created_ms: 1,
            resolve_after_ms: 60_000,
            key_baselines,
        };
        Step::Start {
            plan,
            writes,
            expected_lsn: 0,
            min_commit: 0,
        }
    };

    // Another SQL node commits k1 and k2 at ts = 111 (after our BEGIN at start = 100).
    let mut b1 = batch(1);
    b1.timestamp = 111;
    b1.writes = vec![
        WriteOp::Put {
            key: k1.clone(),
            value: B::from_static(b"node2_v1"),
        },
        WriteOp::Put {
            key: k2.clone(),
            value: B::from_static(b"node2_k2"),
        },
    ];
    step(&m, 4, Action::Batch(b1)).await.unwrap();

    // 1. Unlocked RR write (start = 100, no key_baselines) MUST still fail with WriteConflict.
    let mut rr_unlocked = make_step(
        100,
        vec![WriteOp::Put {
            key: k1.clone(),
            value: B::from_static(b"rr_unlocked"),
        }],
        BTreeMap::new(),
    );
    let probe_unlocked = m.prefetch_write(&rr_unlocked).await.unwrap();
    assert!(matches!(
        m.validate_transaction_with_probe(&mut rr_unlocked, Some(&probe_unlocked))
            .await,
        Err(E::WriteConflict(_))
    ));
    assert!(matches!(
        m.validate_transaction(&mut rr_unlocked).await,
        Err(E::WriteConflict(_))
    ));

    // 2. Cross-node READ COMMITTED (start = 100, stmt_ts baseline = 112 >= 111) MUST pass
    //    validation (both with and without WriteProbe) and commit cleanly at min_commit > 112!
    let mut rc_step = make_step(
        100,
        vec![WriteOp::Put {
            key: k1.clone(),
            value: B::from_static(b"rc_v2"),
        }],
        BTreeMap::from([(k1.clone(), 112)]),
    );
    let probe_rc = m.prefetch_write(&rc_step).await.unwrap();
    m.validate_transaction_with_probe(&mut rc_step, Some(&probe_rc))
        .await
        .expect("RC write with stmt_ts baseline >= 111 must not spuriously conflict");
    let Step::Start { min_commit: rc_commit_ts, .. } = &rc_step else {
        unreachable!()
    };
    assert!(
        *rc_commit_ts > 112,
        "commit ts must advance past max key_baseline"
    );
    let ResultData::Transaction(rc_st) = step(&m, 5, Action::Transaction(Box::new(rc_step)))
        .await
        .unwrap()
    else {
        panic!("expected Transaction result")
    };
    let committed_rc_ts = rc_st.verdict().unwrap().commit.unwrap();
    assert_eq!(committed_rc_ts, 113);

    // 3. True conflict: another tx started at 100 with stale baseline 112 for k1 MUST abort
    //    now that k1 was committed at 113 > 112!
    let mut stale_rc = make_step(
        100,
        vec![WriteOp::Put {
            key: k1.clone(),
            value: B::from_static(b"stale_rc"),
        }],
        BTreeMap::from([(k1.clone(), 112)]),
    );
    let probe_stale = m.prefetch_write(&stale_rc).await.unwrap();
    assert!(matches!(
        m.validate_transaction_with_probe(&mut stale_rc, Some(&probe_stale))
            .await,
        Err(E::WriteConflict(_))
    ));
    assert!(matches!(
        m.validate_transaction(&mut stale_rc).await,
        Err(E::WriteConflict(_))
    ));

    // 4. Cross-node RR + FOR UPDATE: k1 was locked & verified at 114 (>= 113), while k2 was NOT
    //    locked (still baseline start=100 < 111). Writing BOTH must abort because k2 conflicts!
    let mut mixed_step = make_step(
        100,
        vec![
            WriteOp::Put {
                key: k1.clone(),
                value: B::from_static(b"rr_locked_k1"),
            },
            WriteOp::Put {
                key: k2.clone(),
                value: B::from_static(b"rr_unlocked_k2"),
            },
        ],
        BTreeMap::from([(k1.clone(), 114)]),
    );
    let probe_mixed = m.prefetch_write(&mixed_step).await.unwrap();
    assert!(matches!(
        m.validate_transaction_with_probe(&mut mixed_step, Some(&probe_mixed))
            .await,
        Err(E::WriteConflict(_))
    ));
    assert!(matches!(
        m.validate_transaction(&mut mixed_step).await,
        Err(E::WriteConflict(_))
    ));

    // 5. Cross-node RR + FOR UPDATE writing ONLY the locked k1 (verified_ts = 114) commits cleanly!
    let mut rr_for_update = make_step(
        100,
        vec![WriteOp::Put {
            key: k1.clone(),
            value: B::from_static(b"rr_for_update_v3"),
        }],
        BTreeMap::from([(k1.clone(), 114)]),
    );
    let probe_rr = m.prefetch_write(&rr_for_update).await.unwrap();
    m.validate_transaction_with_probe(&mut rr_for_update, Some(&probe_rr))
        .await
        .expect("RR + FOR UPDATE write with verified_ts baseline >= 113 must pass");
    step(&m, 6, Action::Transaction(Box::new(rr_for_update)))
        .await
        .unwrap();
    let vis = m.cursor().visible_ts;
    assert_eq!(
        m.view().get_raw(&k1, vis).await.unwrap().unwrap(),
        B::from_static(b"rr_for_update_v3")
    );

    // 6. Serde JSON backward compatibility: Plan without key_baselines field deserializes with empty map.
    let plan_with_bl = Plan {
        id: Uuid::new_v4(),
        tenant: 1,
        start: 100,
        instance: inst,
        round: 1,
        schema: 1,
        tables: vec![1],
        guard: clock,
        protocol: Protocol::One,
        primary: m.group.id,
        participants: BTreeMap::new(),
        created_ms: 1,
        resolve_after_ms: 60_000,
        key_baselines: BTreeMap::new(),
    };
    let mut json_val = serde_json::to_value(&plan_with_bl).unwrap();
    json_val.as_object_mut().unwrap().remove("key_baselines");
    let decoded: Plan = serde_json::from_value(json_val).unwrap();
    assert!(decoded.key_baselines.is_empty());
    assert_eq!(decoded.conflict_baseline(b"any"), 100);
}

#[tokio::test]
async fn sec_cd21_data_machine_rejects_cluster_meta_and_non_tenant_keys() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};

    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard { identity: s.identity, revision: 1, exclusive: 100_000 };
    step(&m, 5, Action::ReadFloor { proof: clock, observed: 50_000 }).await.unwrap();
    let inst = Uuid::new_v4();

    let evil_keys = [
        B::from_static(crate::mvcc_lock::DIST_MAX_READ_TS_FLOOR_KEY), // NS_CLUSTER_META (0x00)
        B::from_static(b"arbitrary_unprefixed_key"),
        tk(2, b"wrong_tenant"),
        B::new(),
    ];

    let mut idx = 5u64;
    for evil in &evil_keys {
        // 1. Action::Batch rejects non-NS_TENANT / wrong-tenant keys.
        idx += 1;
        let mut b = batch(1);
        b.writes = vec![WriteOp::Put { key: evil.clone(), value: B::from_static(b"bad") }];
        assert!(step(&m, idx, Action::Batch(b)).await.is_err(), "Batch must reject key {evil:?}");

        // 2. Action::FastWave rejects non-NS_TENANT / wrong-tenant keys.
        idx += 1;
        let fw = Action::FastWave {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 0,
            created_ms: 10,
            entries: vec![FastWaveEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 101,
                row_key: Some(evil.clone()),
                row_val: Some(B::from_static(b"bad")),
                receipt_key: B::new(),
                receipt_val: B::new(),
                extra_receipts: Vec::new(),
            }],
        };
        assert!(step(&m, idx, fw).await.is_err(), "FastWave must reject key {evil:?}");

        // 3. Action::FastBatch rejects non-NS_TENANT / wrong-tenant keys.
        idx += 1;
        let fb = Action::FastBatch {
            round: 1,
            epoch: 1,
            schema: 1,
            guard: clock,
            expected_lsn: 0,
            created_ms: 10,
            tenant: 1,
            instance: inst,
            commit_ts: 101,
            rows: vec![(evil.clone(), B::from_static(b"bad"))],
            extra_writes: Vec::new(),
            receipt_key: B::new(),
            receipt_val: B::new(),
        };
        assert!(step(&m, idx, fb).await.is_err(), "FastBatch must reject key {evil:?}");

        // 4. Step::Start rejects non-NS_TENANT / wrong-tenant keys.
        idx += 1;
        let writes = vec![WriteOp::Put { key: evil.clone(), value: B::from_static(b"bad") }];
        let plan = Plan {
            id: Uuid::new_v4(),
            tenant: 1,
            start: 100,
            instance: inst,
            round: 1,
            schema: 1,
            tables: vec![1],
            guard: clock,
            protocol: Protocol::One,
            primary: m.group.id,
            participants: BTreeMap::from([(m.group.id, Participant::new(m.group.uuid, 1, &writes).unwrap())]),
            created_ms: 1,
            resolve_after_ms: 60_000,
            key_baselines: BTreeMap::new(),
        };
        let st = Step::Start { plan, writes, expected_lsn: 0, min_commit: 101 };
        assert!(step(&m, idx, Action::Transaction(Box::new(st))).await.is_err(), "Step::Start must reject key {evil:?}");
    }
    assert_eq!(m.cursor().lsn, 0, "no rejected write may advance DataMachine LSN");
}

#[tokio::test]
async fn sec_cd22_data_machine_load_rejects_corrupted_prewrite_bytes() {
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step};

    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position { group: m.meta, index: 4, term: 1 };
    step(&m, 3, Action::Activate { decision: act_at }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard { identity: s.identity, revision: 1, exclusive: 100_000 };
    let g3_uuid = s.groups().nth(2).unwrap().uuid;

    // Prepare a 2PC transaction so `redo`, `locks`, `records`, and `prewrite_bytes > 0` are populated.
    let w_p = vec![WriteOp::Put { key: tk(1, b"pw_k1"), value: B::from_static(b"pw_val_12345") }];
    let w_s = vec![WriteOp::Put { key: tk(1, b"pw_k2"), value: B::from_static(b"pw_val_67890") }];
    let plan = Plan {
        id: Uuid::new_v4(),
        tenant: 1,
        start: 100,
        instance: Uuid::new_v4(),
        round: 1,
        schema: 1,
        tables: vec![1],
        guard: clock,
        protocol: Protocol::Two,
        primary: m.group.id,
        participants: BTreeMap::from([
            (m.group.id, Participant::new(m.group.uuid, 1, &w_p).unwrap()),
            (3, Participant::new(g3_uuid, 1, &w_s).unwrap()),
        ]),
        created_ms: 1,
        resolve_after_ms: 60_000,
        key_baselines: BTreeMap::new(),
    };
    step(
        &m,
        5,
        Action::Transaction(Box::new(Step::Start {
            plan,
            writes: w_p,
            expected_lsn: 0,
            min_commit: 101,
        })),
    )
    .await
    .unwrap();
    step(&m, 6, protect(&m, 5)).await.unwrap();
    assert!(m.cursor().prewrite_bytes > 0);
    let at = pos(&m, 5);
    let valid_snap = m.checkpoint(at).await.unwrap().expect("checkpoint image");

    // 1. Valid snapshot loads cleanly.
    let ok_copy = machine(&s, store.clone()).await;
    ok_copy.restore(at, &valid_snap).await.unwrap();
    assert_eq!(ok_copy.cursor().prewrite_bytes, m.cursor().prewrite_bytes);

    // 2. Under-reported `prewrite_bytes` (which previously caused debug underflow panic / release u64::MAX wrap)
    //    MUST be rejected with Corruption during `DataMachine::load`!
    let under_snap = checkpoint::mutate_snapshot_state_for_test(&valid_snap, |st| {
        st.cursor.prewrite_bytes = st.cursor.prewrite_bytes.saturating_sub(1);
    });
    let bad_copy1 = machine(&s, store.clone()).await;
    assert!(
        matches!(bad_copy1.restore(at, &under_snap).await, Err(E::Corruption(_))),
        "under-reported prewrite_bytes must fail load with Corruption"
    );

    // 3. Over-reported `prewrite_bytes` MUST also be rejected with Corruption!
    let over_snap = checkpoint::mutate_snapshot_state_for_test(&valid_snap, |st| {
        st.cursor.prewrite_bytes += 1;
    });
    let bad_copy2 = machine(&s, store).await;
    assert!(
        matches!(bad_copy2.restore(at, &over_snap).await, Err(E::Corruption(_))),
        "over-reported prewrite_bytes must fail load with Corruption"
    );
}

#[tokio::test]
async fn strict_mode_fast_wave_fast_batch_hold_private_record_strict_journal_and_replay_cleanly() {
    use simpledb_common::codec;
    use simpledb_common::native::ClockGuard;
    use transaction::{Participant, Plan, Protocol, Step, audit_archive};

    let s = spec(Mode::Strict);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act_at = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: act_at })
        .await
        .unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();
    let clock = ClockGuard {
        identity: s.identity,
        revision: 1,
        exclusive: 100_000,
    };
    let inst = Uuid::new_v4();

    // Even before cur.clock is populated, passing hint_guard authorizes check_fast_write_gate.
    let rk_hot = codec::encode_row_key_from_pk_bytes(1, 7, b"strict_hot");
    let rk_other = codec::encode_row_key_from_pk_bytes(1, 7, b"strict_other");
    let rk_disjoint = codec::encode_row_key_from_pk_bytes(1, 7, b"strict_disjoint");
    assert!(
        m.check_fast_write_gate(inst, 1, 100, &[rk_hot.as_ref()], None)
            .unwrap()
            .is_none()
    );
    let (round, epoch, vis_ts, g) = m
        .check_fast_write_gate(inst, 1, 100, &[rk_hot.as_ref()], Some(clock))
        .unwrap()
        .expect("hint_guard unlocks initial Mode::Strict fast write");
    assert_eq!((round, epoch, vis_ts, g), (1, 1, 0, clock));

    let rck1 = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 11u128)));
    let rck2 = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 12u128)));
    let rck2_folded =
        codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 13u128)));
    let rck_b = codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{:032x}", 14u128)));
    let rval = codec::encode_idem_value(u64::MAX, b"OK");

    // 1. Apply FastWave (with folded hot-key updates + extra_receipts) in Mode::Strict.
    let fw_action = Action::FastWave {
        round: 1,
        epoch: 1,
        schema: 1,
        guard: clock,
        expected_lsn: 0,
        created_ms: 2000,
        entries: vec![
            FastWaveEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 101,
                row_key: Some(rk_hot.clone()),
                row_val: Some(B::from_static(b"strict_v1")),
                receipt_key: rck1.clone(),
                receipt_val: rval.clone(),
                extra_receipts: Vec::new(),
            },
            FastWaveEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 103,
                row_key: Some(rk_hot.clone()),
                row_val: Some(B::from_static(b"strict_v2")),
                receipt_key: rck2.clone(),
                receipt_val: rval.clone(),
                extra_receipts: vec![(rck2_folded.clone(), rval.clone())],
            },
        ],
    };
    let ResultData::FastWave(n) = step(&m, 5, fw_action.clone()).await.unwrap() else {
        panic!("expected FastWave(2)");
    };
    assert_eq!(n, 2);

    // CRITICAL Mode::Strict invariant: versions MUST stay private/held until Action::Protect!
    let cur = m.cursor();
    assert_eq!(cur.lsn, 2);
    assert_eq!(cur.timestamp, 103);
    assert_eq!(cur.visible_lsn, 0);
    assert_eq!(cur.visible_ts, 0);
    assert_eq!(cur.pending_writes, 1);
    assert!(m.waiting_for_publication(101));
    assert!(m.waiting_for_publication(102));
    assert!(!m.waiting_for_publication(100));
    assert!(matches!(
        m.view().get_raw(&rk_hot, 200).await,
        Err(E::ReplicaStale { .. })
    ));
    assert!(m.read_live_row(&rk_hot, 200).await.unwrap().is_none());
    // Private lock returns ServerBusy("waiting for publication") for overlapping fast writes on
    // `rk_hot` or `rck2_folded` (matching `Transaction::check_key`), while disjoint keys remain open.
    assert!(matches!(
        m.check_fast_write_gate(inst, 1, 0, &[rk_hot.as_ref()], None),
        Err(E::ServerBusy(ref msg)) if msg == "waiting for publication"
    ));
    assert!(matches!(
        m.check_fast_write_gate(inst, 1, 0, &[rck2_folded.as_ref()], None),
        Err(E::ServerBusy(ref msg)) if msg == "waiting for publication"
    ));
    assert!(
        m.check_fast_write_gate(inst, 1, 0, &[rk_disjoint.as_ref()], None)
            .unwrap()
            .is_some()
    );

    // BUG-S1: empty-ops FastWaveEntry (including empty extra_receipts) MUST be rejected.
    let empty_fw = Action::FastWave {
        round: 1,
        epoch: 1,
        schema: 1,
        guard: clock,
        expected_lsn: 2,
        created_ms: 2001,
        entries: vec![FastWaveEntry {
            tenant: 1,
            instance: inst,
            commit_ts: 105,
            row_key: None,
            row_val: None,
            receipt_key: B::new(),
            receipt_val: B::new(),
            extra_receipts: vec![(B::new(), B::new())],
        }],
    };
    assert!(step(&m, 6, empty_fw).await.is_err());

    // BUG-C1: Protocol::AsyncOneRtt MUST remain strictly forbidden in Mode::Strict!
    let w_a1 = vec![WriteOp::Put {
        key: rk_other.clone(),
        value: B::from_static(b"no-1rtt"),
    }];
    let g3_uuid = s.groups().nth(2).unwrap().uuid;
    let plan_1rtt = Plan {
        id: Uuid::new_v4(),
        tenant: 1,
        start: 104,
        instance: inst,
        round: 1,
        schema: 1,
        tables: vec![7],
        guard: clock,
        protocol: Protocol::AsyncOneRtt,
        primary: m.group.id,
        participants: BTreeMap::from([
            (
                m.group.id,
                Participant::new(m.group.uuid, 1, &w_a1).unwrap(),
            ),
            (3, Participant::new(g3_uuid, 1, &w_a1).unwrap()),
        ]),
        created_ms: 2001,
        resolve_after_ms: 62_000,
        key_baselines: BTreeMap::new(),
    };
    assert!(
        step(
            &m,
            6,
            Action::Transaction(Box::new(Step::Start {
                plan: plan_1rtt,
                writes: w_a1,
                expected_lsn: 2,
                min_commit: 105,
            }))
        )
        .await
        .is_err(),
        "BUG-C1: Mode::Strict must strictly reject Protocol::AsyncOneRtt"
    );

    // 2. Apply FastBatch + FastBatchWave on disjoint keys while index 5 is still pending.
    let rk_b1 = codec::encode_row_key_from_pk_bytes(1, 7, b"sb1");
    let rk_b2 = codec::encode_row_key_from_pk_bytes(1, 7, b"sb2");
    let ik_b1 = codec::encode_index_key_ordered(
        1,
        7,
        1,
        &[simpledb_common::Datum::Int64(99)],
        &[],
        Some(b"sb1"),
    );
    let fb_action = Action::FastBatch {
        round: 1,
        epoch: 1,
        schema: 1,
        guard: clock,
        expected_lsn: 2,
        created_ms: 2002,
        tenant: 1,
        instance: inst,
        commit_ts: 105,
        rows: vec![
            (rk_b1.clone(), B::from_static(b"sbv1")),
            (rk_b2.clone(), B::from_static(b"sbv2")),
        ],
        extra_writes: vec![(ik_b1.clone(), B::new())],
        receipt_key: rck_b.clone(),
        receipt_val: rval.clone(),
    };
    let ResultData::FastWave(bn) = step(&m, 6, fb_action.clone()).await.unwrap() else {
        panic!("expected FastWave(1)");
    };
    assert_eq!(bn, 1);

    let rk_w1 = codec::encode_row_key_from_pk_bytes(1, 7, b"sw1");
    let rk_w2 = codec::encode_row_key_from_pk_bytes(1, 7, b"sw2");
    let fbw_action = Action::FastBatchWave {
        round: 1,
        epoch: 1,
        schema: 1,
        guard: clock,
        expected_lsn: 3,
        created_ms: 2003,
        batches: vec![
            FastBatchEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 107,
                rows: vec![(rk_w1.clone(), B::from_static(b"swv1"))],
                extra_writes: Vec::new(),
                receipt_key: B::new(),
                receipt_val: B::new(),
            },
            FastBatchEntry {
                tenant: 1,
                instance: inst,
                commit_ts: 109,
                rows: vec![(rk_w2.clone(), B::from_static(b"swv2"))],
                extra_writes: Vec::new(),
                receipt_key: B::new(),
                receipt_val: B::new(),
            },
        ],
    };
    let ResultData::FastWave(wn) = step(&m, 7, fbw_action.clone()).await.unwrap() else {
        panic!("expected FastWave(2)");
    };
    assert_eq!(wn, 2);

    // Verify exact strict::Journal window & strict::select selection across indices 5, 6, 7.
    let win = m.strict_window(3, 1).unwrap();
    assert!(!win.needs_cut);
    assert_eq!(win.len(), 3);
    let sel = strict::select(&BTreeMap::from([(m.group.id, win)]), None).unwrap();
    assert!(sel.open.is_empty());
    assert_eq!(sel.ends[&m.group.id], (pos(&m, 7), 5));
    m.strict_target(3, 1, pos(&m, 7), 5).unwrap();

    // Unprotected checkpoint MUST be refused, while non-truncating backup + restore preserves held state.
    assert!(m.checkpoint(pos(&m, 7)).await.unwrap().is_none());
    let unexposed_backup = m.backup(pos(&m, 7)).await.unwrap().unwrap();
    let cold_unexposed = machine(&s, store.clone()).await;
    cold_unexposed
        .restore(pos(&m, 7), &unexposed_backup)
        .await
        .unwrap();
    assert_eq!(cold_unexposed.cursor().visible_lsn, 0);
    assert_eq!(cold_unexposed.cursor().lsn, 5);
    assert!(cold_unexposed.waiting_for_publication(109));

    // 3. Apply Action::Protect covering index 7 -> exposes ALL held FastWave/FastBatch/FastBatchWave rows!
    let proof = Published {
        strict_delta: true,
        identity: s.identity,
        sequence: 4,
        round: 0,
        manifest: [8; 32],
        through: BTreeMap::from([(m.group.uuid, 7)]),
    };
    step(&m, 8, Action::Protect(proof.clone())).await.unwrap();
    let cur = m.cursor();
    assert_eq!(cur.visible_lsn, 5);
    assert_eq!(cur.visible_ts, 109);
    assert_eq!(cur.protected_lsn, 5);
    assert_eq!(cur.pending_writes, 0);
    assert!(!m.waiting_for_publication(u64::MAX));
    assert_eq!(m.active.read().state.transactions.record_count(), 0);

    let v = m.view();
    assert_eq!(
        v.get_raw(&rk_hot, 101).await.unwrap().unwrap(),
        b"strict_v1".as_slice()
    );
    assert_eq!(
        v.get_raw(&rk_hot, 109).await.unwrap().unwrap(),
        b"strict_v2".as_slice()
    );
    assert_eq!(v.get_raw(&rck2_folded, 109).await.unwrap().unwrap(), rval);
    assert_eq!(
        v.get_raw(&rk_b1, 109).await.unwrap().unwrap(),
        b"sbv1".as_slice()
    );
    assert_eq!(
        v.get_raw(&rk_b2, 109).await.unwrap().unwrap(),
        b"sbv2".as_slice()
    );
    assert_eq!(
        v.get_raw(&ik_b1, 109).await.unwrap().unwrap(),
        b"".as_slice()
    );
    assert_eq!(
        v.get_raw(&rk_w1, 109).await.unwrap().unwrap(),
        b"swv1".as_slice()
    );
    assert_eq!(
        v.get_raw(&rk_w2, 109).await.unwrap().unwrap(),
        b"swv2".as_slice()
    );

    // audit_archive passes cleanly with zero unresolved prepares and zero pending/private leftovers.
    assert_eq!(
        audit_archive(&BTreeMap::from([(m.group.id, m.clone())]), None).unwrap(),
        (0, 0)
    );

    // Checkpoint + cold restore succeeds cleanly post-Protect.
    let ckpt = m.checkpoint(pos(&m, 7)).await.unwrap().unwrap();
    let cold = machine(&s, store.clone()).await;
    cold.restore(pos(&m, 7), &ckpt).await.unwrap();
    assert_eq!(cold.audit_view().await.unwrap(), m.audit_view().await.unwrap());

    // Simulate offline DR replay on a fresh Strict DataMachine using expose_restored(&proof).
    let replayed = machine(&s, store).await;
    init(&s, &replayed).await;
    step(&replayed, 3, Action::Activate { decision: act_at })
        .await
        .unwrap();
    step(&replayed, 4, protect(&replayed, 3)).await.unwrap();
    step(&replayed, 5, fw_action).await.unwrap();
    step(&replayed, 6, fb_action).await.unwrap();
    step(&replayed, 7, fbw_action).await.unwrap();
    replayed.expose_restored(&proof).unwrap();
    assert_eq!(
        audit_archive(&BTreeMap::from([(replayed.group.id, replayed.clone())]), None).unwrap(),
        (0, 0)
    );
    assert_eq!(
        replayed.audit_view().await.unwrap(),
        m.audit_view().await.unwrap()
    );
}

#[tokio::test]
async fn drop_tenant_purges_all_key_classes_reclaims_sst_space_and_survives_checkpoint() {
    use simpledb_common::{Datum, codec, jsonb::CanonicalJsonVal, native::ClockGuard};
    use gate::{Barrier, Decision, Operation};
    use transaction::{Participant, Plan, Protocol, Status, Step};

    let s = spec(Mode::Balanced);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: act }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();

    // Defense-in-depth: rejecting tenant 0 and DEFAULT_TENANT_ID (1).
    assert!(matches!(
        step(
            &m,
            5,
            Action::DropTenant {
                tenant: 0,
                ts: 101,
                round: 1
            }
        )
        .await,
        Err(E::Forbidden(_))
    ));
    assert!(matches!(
        step(
            &m,
            5,
            Action::DropTenant {
                tenant: simpledb_common::DEFAULT_TENANT_ID,
                ts: 101,
                round: 1
            }
        )
        .await,
        Err(E::Forbidden(_))
    ));

    // Seed Tenant 1 (default), Tenant 2 (to drop), and Tenant 3 (survivor) across ALL key classes:
    // rows, secondary indexes, JSON inverted indexes, blobs, MVCC locks/writes/data, receipts.
    let big_val = B::from(vec![b'A'; 4096]);
    let t1_row = codec::encode_row_key(1, 10, &[Datum::Int64(1)]);
    let t2_row_sst = codec::encode_row_key(2, 20, &[Datum::Int64(1)]);
    let t2_idx_sst =
        codec::encode_index_key_ordered(2, 20, 1, &[Datum::Int64(42)], &[], Some(b"pk1"));
    let t2_inv_sst = codec::encode_inverted_index_key(
        2,
        20,
        2,
        1,
        &CanonicalJsonVal::String("hello".into()),
        b"pk1",
    );
    let t2_blob_sst = codec::encode_blob_key(2, 20, b"pk1", 3);
    let t2_lk = codec::encode_mvcc_lock_key(2, 20, b"lk_active");
    let t2_wr = codec::encode_mvcc_write_key(2, 20, b"lk1", 101);
    let t2_da = codec::encode_mvcc_data_key(2, 20, b"lk1", 100);
    let t2_rc = codec::encode_idem_key(2, &codec::tx_receipt_idem_key("rc-t2-1"));
    let t3_row = codec::encode_row_key(3, 30, &[Datum::Int64(1)]);

    let lk_payload = crate::mvcc_lock::MvccLock {
        lock_type: crate::mvcc_lock::LockKind::Put,
        start_ts: 100,
        primary_key: B::from_static(b"lk_active"),
        primary_partition: 0,
        ttl_ms: 60_000,
        created_unix_ms: 1,
        min_commit_ts: 101,
        use_async_commit: false,
        secondaries: Vec::new(),
        short_value: None,
    }
    .encode()
    .unwrap();
    let wr_payload = crate::mvcc_lock::MvccWrite {
        start_ts: 100,
        kind: crate::mvcc_lock::MvccWriteKind::PutDataRef,
        has_overlapped_rollback: false,
    }
    .encode()
    .unwrap();

    let mut i = 5u64;
    let mut b1 = batch(1);
    b1.tenant = 1;
    b1.timestamp = 101;
    b1.writes = vec![WriteOp::Put {
        key: t1_row.clone(),
        value: B::from_static(b"t1-keep"),
    }];
    step(&m, i, Action::Batch(b1)).await.unwrap();
    i += 1;

    let mut b2 = batch(2);
    b2.tenant = 2;
    b2.timestamp = 103;
    b2.writes = vec![
        WriteOp::Put { key: t2_row_sst.clone(), value: big_val.clone() },
        WriteOp::Put { key: t2_idx_sst.clone(), value: B::from_static(b"idx") },
        WriteOp::Put { key: t2_inv_sst.clone(), value: B::new() },
        WriteOp::Put { key: t2_blob_sst.clone(), value: big_val.clone() },
        WriteOp::Put { key: t2_lk.clone(), value: lk_payload },
        WriteOp::Put { key: t2_wr.clone(), value: wr_payload },
        WriteOp::Put { key: t2_da.clone(), value: big_val.clone() },
        WriteOp::Put { key: t2_rc.clone(), value: codec::encode_idem_value(u64::MAX, b"OK") },
    ];
    step(&m, i, Action::Batch(b2)).await.unwrap();
    i += 1;

    let mut b3 = batch(3);
    b3.tenant = 3;
    b3.timestamp = 105;
    b3.writes = vec![WriteOp::Put {
        key: t3_row.clone(),
        value: B::from_static(b"t3-keep"),
    }];
    step(&m, i, Action::Batch(b3)).await.unwrap();
    i += 1;

    // Flush Batch 1..3 to L0 SST so Tenant 2 occupies real SST bytes on object store.
    step(&m, i, Action::Freeze { through: 3 }).await.unwrap();
    i += 1;
    let fl = m.plan_flush().await.unwrap().unwrap();
    fl.upload().await.unwrap();
    step(&m, i, Action::Install(fl.plan)).await.unwrap();
    i += 1;
    let bytes_before_drop = m.live_object_bytes();
    assert!(bytes_before_drop > 0);
    assert!(m.tenant_storage_bytes(2) > 8192);
    assert!(m.tenant_storage_bytes(1) > 0);
    assert!(m.tenant_storage_bytes(3) > 0);
    assert_eq!(
        m.active.read().core.lock_table.min_active_lock_start_ts(),
        Some(100)
    );

    // Also add an in-MemTable row + an unresolved 2PC prewrite for Tenant 2.
    let t2_row_mem = codec::encode_row_key(2, 20, &[Datum::Int64(2)]);
    let mut b4 = batch(4);
    b4.tenant = 2;
    b4.timestamp = 107;
    b4.writes = vec![WriteOp::Put {
        key: t2_row_mem.clone(),
        value: big_val.clone(),
    }];
    step(&m, i, Action::Batch(b4)).await.unwrap();
    i += 1;

    let clock = ClockGuard {
        identity: s.identity,
        revision: 1,
        exclusive: 100_000,
    };
    let t2_2pc_key = codec::encode_row_key(2, 20, &[Datum::Int64(99)]);
    let t2_2pc_writes = vec![WriteOp::Put {
        key: t2_2pc_key.clone(),
        value: B::from_static(b"pending-2pc"),
    }];
    // Create a second shard (`m3`) to test cross-shard 2PC settlement before DropTenant:
    // Action::DropTenant MUST refuse while Prepared or incomplete Final transactions exist
    // so racing 2PC never hits permanent "prewrite absent" or bricks Freeze/Seal.
    let g3 = s.groups().nth(2).unwrap();
    let m3 = DataMachine::new(&s, g3.clone(), StorageConfig::default(), store.clone(), None)
        .await
        .unwrap();
    init(&s, &m3).await;
    step(&m3, 3, Action::Activate { decision: act }).await.unwrap();
    step(&m3, 4, protect(&m3, 3)).await.unwrap();
    let mut m3_i = 5u64;

    let plan2 = Plan {
        id: Uuid::new_v4(),
        tenant: 2,
        start: 108,
        instance: Uuid::new_v4(),
        round: 1,
        schema: 1,
        tables: vec![20],
        guard: clock,
        protocol: Protocol::Two,
        primary: m.group.id,
        participants: BTreeMap::from([
            (
                m.group.id,
                Participant::new(m.group.uuid, 1, &t2_2pc_writes).unwrap(),
            ),
            (g3.id, Participant::new(g3.uuid, 1, &t2_2pc_writes).unwrap()),
        ]),
        created_ms: 10,
        resolve_after_ms: 60_000,
        key_baselines: BTreeMap::new(),
    };
    let ResultData::Transaction(tr_primary) = step(
        &m,
        i,
        Action::Transaction(Box::new(Step::Start {
            plan: plan2.clone(),
            writes: t2_2pc_writes.clone(),
            expected_lsn: 4,
            min_commit: 109,
        })),
    )
    .await
    .unwrap()
    else {
        panic!("expected primary Prepared");
    };
    let Status::Prepared(_, w_primary) = *tr_primary else {
        panic!("expected Status::Prepared on primary");
    };
    i += 1;

    let ResultData::Transaction(tr_sec) = step(
        &m3,
        m3_i,
        Action::Transaction(Box::new(Step::Start {
            plan: plan2.clone(),
            writes: t2_2pc_writes.clone(),
            expected_lsn: 0,
            min_commit: 109,
        })),
    )
    .await
    .unwrap()
    else {
        panic!("expected secondary Prepared");
    };
    let Status::Prepared(_, w_sec) = *tr_sec else {
        panic!("expected Status::Prepared on secondary");
    };
    m3_i += 1;
    assert!(m.cursor().prewrite_bytes > 0);
    assert!(m3.cursor().prewrite_bytes > 0);

    // DropTenant MUST refuse while Prepared prewrites exist on primary or secondary.
    assert!(matches!(
        step(
            &m,
            i,
            Action::DropTenant {
                tenant: 2,
                ts: 121,
                round: 1
            }
        )
        .await,
        Err(E::ServerBusy(_))
    ));
    i += 1;
    assert!(matches!(
        step(
            &m3,
            m3_i,
            Action::DropTenant {
                tenant: 2,
                ts: 121,
                round: 1
            }
        )
        .await,
        Err(E::ServerBusy(_))
    ));
    m3_i += 1;

    // Decide commit on primary (`Status::Final { complete: false }`): DropTenant STILL refuses
    // on both primary and secondary until secondary resolves and primary completes!
    let ResultData::Transaction(tr_dec) = step(
        &m,
        i,
        Action::Transaction(Box::new(Step::Decide {
            plan: plan2.clone(),
            commit: Some(115),
            prepared: BTreeMap::from([(m.group.id, w_primary), (g3.id, w_sec)]),
        })),
    )
    .await
    .unwrap()
    else {
        panic!("expected primary Verdict");
    };
    let Status::Final {
        verdict,
        complete: false,
        ..
    } = *tr_dec
    else {
        panic!("expected incomplete Final on primary");
    };
    i += 1;
    assert!(matches!(
        step(
            &m,
            i,
            Action::DropTenant {
                tenant: 2,
                ts: 121,
                round: 1
            }
        )
        .await,
        Err(E::ServerBusy(_))
    ));
    i += 1;

    // Secondary resolves cleanly (no "prewrite absent"!) and primary completes.
    let ResultData::Transaction(tr_res) = step(
        &m3,
        m3_i,
        Action::Transaction(Box::new(Step::Resolve(verdict))),
    )
    .await
    .unwrap()
    else {
        panic!("expected secondary Resolve Final");
    };
    let Status::Final {
        local: app_sec,
        complete: true,
        ..
    } = *tr_res
    else {
        panic!("expected complete Final on secondary");
    };
    m3_i += 1;
    step(
        &m,
        i,
        Action::Transaction(Box::new(Step::Complete {
            tx: plan2.id,
            proofs: BTreeMap::from([(g3.id, app_sec)]),
        })),
    )
    .await
    .unwrap();
    i += 1;
    assert_eq!(m.cursor().prewrite_bytes, 0);
    assert_eq!(m3.cursor().prewrite_bytes, 0);

    // Now Action::DropTenant { tenant: 2, ts: 121, round: 1 } succeeds on both shards
    // and purges the committed 2PC key too!
    let drop_ts = 121u64;
    let ResultData::DroppedTenant { at: drop_at, .. } = step(
        &m,
        i,
        Action::DropTenant {
            tenant: 2,
            ts: drop_ts,
            round: 1,
        },
    )
    .await
    .unwrap()
    else {
        panic!("expected ResultData::DroppedTenant");
    };
    assert_eq!(drop_at.index, i);
    i += 1;
    step(
        &m3,
        m3_i,
        Action::DropTenant {
            tenant: 2,
            ts: drop_ts,
            round: 1,
        },
    )
    .await
    .unwrap();
    assert_eq!(m3.view().get_raw(&t2_2pc_key, drop_ts).await.unwrap(), None);

    // Immediate post-drop invariants:
    assert_eq!(m.tenant_storage_bytes(2), 0);
    assert!(m.tenant_storage_bytes(1) > 0);
    assert!(m.tenant_storage_bytes(3) > 0);
    assert_eq!(m.cursor().prewrite_bytes, 0);
    assert_eq!(
        m.active.read().core.lock_table.min_active_lock_start_ts(),
        None,
        "DropTenant must clear CellLockTable for dropped tenant"
    );
    assert_eq!(
        m.active.read().core.table_write_state(2, 20).0,
        0,
        "DropTenant must clear table_write_state for dropped tenant"
    );
    let v = m.view();
    for k in [
        &t2_row_sst,
        &t2_idx_sst,
        &t2_inv_sst,
        &t2_blob_sst,
        &t2_lk,
        &t2_wr,
        &t2_da,
        &t2_rc,
        &t2_row_mem,
        &t2_2pc_key,
    ] {
        assert_eq!(v.get_raw(k, drop_ts).await.unwrap(), None);
    }
    let t2_scan = v
        .scan_raw(&codec::tenant_key_prefix(2), &codec::tenant_key_end(2), drop_ts)
        .await
        .unwrap();
    assert!(t2_scan.is_empty());
    assert_eq!(
        v.get_raw(&t1_row, drop_ts).await.unwrap().unwrap(),
        b"t1-keep".as_slice()
    );
    assert_eq!(
        v.get_raw(&t3_row, drop_ts).await.unwrap().unwrap(),
        b"t3-keep".as_slice()
    );

    // Defense-in-depth: late writes for dropped Tenant 2 MUST be rejected.
    let mut late = batch(6);
    late.tenant = 2;
    late.expected_lsn = m.cursor().lsn;
    late.timestamp = drop_ts + 2;
    late.writes = vec![WriteOp::Put {
        key: t2_row_mem.clone(),
        value: B::from_static(b"zombie"),
    }];
    assert!(matches!(
        step(&m, i, Action::Batch(late)).await,
        Err(E::TenantSuspended(_))
    ));
    i += 1;

    // Multi-tenant vs single-tenant FastWave / FastBatchWave error isolation:
    // single-tenant dropped waves return TenantSuspended, while multi-tenant waves return
    // WriterFenced so healthy tenants fall back independently without error leakage.
    let fast_inst = Uuid::new_v4();
    let t3_late = codec::encode_row_key(3, 30, &[Datum::Int64(77)]);
    assert!(matches!(
        step(
            &m,
            i,
            Action::FastWave {
                round: 1,
                epoch: 1,
                schema: 1,
                guard: clock,
                expected_lsn: m.cursor().lsn,
                created_ms: 11,
                entries: vec![FastWaveEntry {
                    tenant: 2,
                    instance: fast_inst,
                    commit_ts: drop_ts + 2,
                    row_key: Some(t2_row_mem.clone()),
                    row_val: Some(B::from_static(b"z")),
                    receipt_key: B::new(),
                    receipt_val: B::new(),
                    extra_receipts: Vec::new(),
                }],
            }
        )
        .await,
        Err(E::TenantSuspended(_))
    ));
    i += 1;
    assert!(matches!(
        step(
            &m,
            i,
            Action::FastWave {
                round: 1,
                epoch: 1,
                schema: 1,
                guard: clock,
                expected_lsn: m.cursor().lsn,
                created_ms: 11,
                entries: vec![
                    FastWaveEntry {
                        tenant: 3,
                        instance: fast_inst,
                        commit_ts: drop_ts + 2,
                        row_key: Some(t3_late.clone()),
                        row_val: Some(B::from_static(b"ok")),
                        receipt_key: B::new(),
                        receipt_val: B::new(),
                        extra_receipts: Vec::new(),
                    },
                    FastWaveEntry {
                        tenant: 2,
                        instance: fast_inst,
                        commit_ts: drop_ts + 4,
                        row_key: Some(t2_row_mem.clone()),
                        row_val: Some(B::from_static(b"z")),
                        receipt_key: B::new(),
                        receipt_val: B::new(),
                        extra_receipts: Vec::new(),
                    },
                ],
            }
        )
        .await,
        Err(E::WriterFenced)
    ));
    i += 1;
    assert!(matches!(
        step(
            &m,
            i,
            Action::FastBatchWave {
                round: 1,
                epoch: 1,
                schema: 1,
                guard: clock,
                expected_lsn: m.cursor().lsn,
                created_ms: 11,
                batches: vec![
                    FastBatchEntry {
                        tenant: 3,
                        instance: fast_inst,
                        commit_ts: drop_ts + 2,
                        rows: vec![(t3_late.clone(), B::from_static(b"ok"))],
                        extra_writes: Vec::new(),
                        receipt_key: B::new(),
                        receipt_val: B::new(),
                    },
                    FastBatchEntry {
                        tenant: 2,
                        instance: fast_inst,
                        commit_ts: drop_ts + 4,
                        rows: vec![(t2_row_mem.clone(), B::from_static(b"z"))],
                        extra_writes: Vec::new(),
                        receipt_key: B::new(),
                        receipt_val: B::new(),
                    },
                ],
            }
        )
        .await,
        Err(E::WriterFenced)
    ));
    i += 1;

    // Idempotent retry of Action::DropTenant succeeds without mutating state.
    assert!(matches!(
        step(
            &m,
            i,
            Action::DropTenant {
                tenant: 2,
                ts: drop_ts + 4,
                round: 1
            }
        )
        .await,
        Ok(ResultData::DroppedTenant { .. })
    ));
    i += 1;

    // Protect + checkpoint/reload BEFORE compaction preserves dropped tenant invisibility!
    step(&m, i, protect(&m, i - 1)).await.unwrap();
    let ckpt_at = pos(&m, i - 1);
    let ckpt = m.checkpoint(ckpt_at).await.unwrap().unwrap();
    let cold_pre = machine(&s, store.clone()).await;
    cold_pre.restore(ckpt_at, &ckpt).await.unwrap();
    assert_eq!(cold_pre.tenant_storage_bytes(2), 0);
    assert_eq!(
        cold_pre.view().get_raw(&t2_row_sst, drop_ts).await.unwrap(),
        None
    );
    assert_eq!(
        cold_pre.view().get_raw(&t1_row, drop_ts).await.unwrap().unwrap(),
        b"t1-keep".as_slice()
    );
    assert_eq!(
        cold_pre.view().get_raw(&t3_row, drop_ts).await.unwrap().unwrap(),
        b"t3-keep".as_slice()
    );
    i += 1;

    // Flush the active MemTable (which holds the 9-byte DropTenant marker) to L0.
    let through = m.cursor().visible_lsn;
    step(&m, i, Action::Freeze { through }).await.unwrap();
    i += 1;
    let fl2 = m.plan_flush().await.unwrap().unwrap();
    fl2.upload().await.unwrap();
    step(&m, i, Action::Install(fl2.plan)).await.unwrap();
    i += 1;

    // Advance GC floor strictly past drop_ts (even on a quiet shard with visible_ts == drop_ts!).
    let gc_barrier = Barrier {
        job: Uuid::new_v4(),
        begin: Position {
            group: m.meta,
            term: 6,
            index: 50,
        },
        operation: Operation::Garbage {
            through: drop_ts + 10,
        },
    };
    step(&m, i, Action::Fence(gc_barrier.clone(), None))
        .await
        .unwrap();
    i += 1;
    step(
        &m,
        i,
        Action::Fence(
            gc_barrier,
            Some(Decision {
                at: Position {
                    group: m.meta,
                    term: 6,
                    index: 51,
                },
                commit: true,
            }),
        ),
    )
    .await
    .unwrap();
    i += 1;

    assert!(
        m.needs_compaction(),
        "needs_compaction must trigger to reclaim dropped tenant SST space"
    );
    let limit = crate::compaction::CompactionIoLimiter::new(0);
    let pin = |_, _| std::future::ready(Ok(()));
    let compact_action = m
        .plan_compaction(&limit, &|| false, pin)
        .await
        .unwrap()
        .expect("compaction must produce CompactHistory reclaiming Tenant 2");
    assert!(matches!(compact_action, Action::CompactHistory(_, _)));
    step(&m, i, compact_action).await.unwrap();
    i += 1;

    // Verify physical SST reclamation: live_object_bytes shrunk dramatically, zero SSTs retain
    // Tenant 2, and Manifest pruned dropped_tenants[2].
    let bytes_after_compact = m.live_object_bytes();
    assert!(
        bytes_after_compact < bytes_before_drop,
        "physical SST bytes must shrink after compacting dropped tenant ({bytes_after_compact} < {bytes_before_drop})"
    );
    let mf = m.manifest();
    assert!(
        !mf.l0_ssts
            .iter()
            .chain(mf.levels.iter().flatten())
            .any(|s| s.tenant_bytes.contains_key(&2)),
        "no remaining SST may reference dropped Tenant 2"
    );
    assert!(
        !mf.dropped_tenants.contains_key(&2),
        "dropped_tenants metadata should be pruned once all SSTs & MemTables are clean"
    );

    // Checkpoint + cold restore AFTER compaction preserves Tenant 1 & Tenant 3 and keeps Tenant 2 gone.
    step(&m, i, protect(&m, i - 1)).await.unwrap();
    let ckpt2_at = pos(&m, i - 1);
    let ckpt2 = m.checkpoint(ckpt2_at).await.unwrap().unwrap();
    let cold_post = machine(&s, store.clone()).await;
    cold_post.restore(ckpt2_at, &ckpt2).await.unwrap();
    let cv = cold_post.view();
    assert_eq!(cv.get_raw(&t1_row, drop_ts).await.unwrap().unwrap(), b"t1-keep".as_slice());
    assert_eq!(cv.get_raw(&t3_row, drop_ts).await.unwrap().unwrap(), b"t3-keep".as_slice());
    assert_eq!(cv.get_raw(&t2_row_sst, drop_ts).await.unwrap(), None);

    // Also verify a shard holding ONLY Tenant 2 compacts down to 0 SSTs (`live_object_bytes == 0`)!
    let m_only = machine(&s, store).await;
    init(&s, &m_only).await;
    step(&m_only, 3, Action::Activate { decision: act }).await.unwrap();
    step(&m_only, 4, protect(&m_only, 3)).await.unwrap();
    let mut bo = batch(1);
    bo.tenant = 2;
    bo.timestamp = 101;
    bo.writes = vec![WriteOp::Put {
        key: t2_row_sst.clone(),
        value: big_val,
    }];
    step(&m_only, 5, Action::Batch(bo)).await.unwrap();
    step(&m_only, 6, Action::Freeze { through: 1 }).await.unwrap();
    let flo = m_only.plan_flush().await.unwrap().unwrap();
    flo.upload().await.unwrap();
    step(&m_only, 7, Action::Install(flo.plan)).await.unwrap();
    assert!(m_only.live_object_bytes() > 0);
    step(&m_only, 8, Action::DropTenant { tenant: 2, ts: 121, round: 1 }).await.unwrap();
    step(&m_only, 9, Action::Freeze { through: 2 }).await.unwrap();
    let flo2 = m_only.plan_flush().await.unwrap().unwrap();
    flo2.upload().await.unwrap();
    step(&m_only, 10, Action::Install(flo2.plan)).await.unwrap();
    let gb = Barrier {
        job: Uuid::new_v4(),
        begin: Position { group: m_only.meta, term: 6, index: 60 },
        operation: Operation::Garbage { through: 130 },
    };
    step(&m_only, 11, Action::Fence(gb.clone(), None)).await.unwrap();
    step(
        &m_only,
        12,
        Action::Fence(
            gb,
            Some(Decision {
                at: Position { group: m_only.meta, term: 6, index: 61 },
                commit: true,
            }),
        ),
    )
    .await
    .unwrap();
    let compact_empty = m_only
        .plan_compaction(&limit, &|| false, pin)
        .await
        .unwrap()
        .expect("single-tenant shard compaction must succeed");
    step(&m_only, 13, compact_empty).await.unwrap();
    assert_eq!(
        m_only.live_object_bytes(),
        0,
        "shard containing only dropped tenant must physically reclaim down to 0 SST bytes"
    );
}

#[tokio::test]
async fn strict_mode_drop_tenant_holds_until_protect_and_replays_cleanly_without_resurrection() {
    use simpledb_common::{Datum, codec};
    use transaction::audit_archive;

    let s = spec(Mode::Strict);
    let store = Osc::new(&simpledb_common::config::ObjectStoreConfig::Memory).unwrap();
    let m = machine(&s, store.clone()).await;
    init(&s, &m).await;
    let act = Position {
        group: m.meta,
        index: 4,
        term: 1,
    };
    step(&m, 3, Action::Activate { decision: act }).await.unwrap();
    step(&m, 4, protect(&m, 3)).await.unwrap();

    let t2_k1 = codec::encode_row_key(2, 10, &[Datum::Int64(1)]);
    let t2_k2 = codec::encode_row_key(2, 10, &[Datum::Int64(2)]);
    let t3_k1 = codec::encode_row_key(3, 10, &[Datum::Int64(1)]);

    let mut b1 = batch(1);
    b1.tenant = 2;
    b1.timestamp = 101;
    b1.writes = vec![WriteOp::Put {
        key: t2_k1.clone(),
        value: B::from_static(b"t2-protected"),
    }];
    let a5 = Action::Batch(b1);
    step(&m, 5, a5.clone()).await.unwrap();
    let mut b2 = batch(2);
    b2.tenant = 3;
    b2.timestamp = 103;
    b2.writes = vec![WriteOp::Put {
        key: t3_k1.clone(),
        value: B::from_static(b"t3-protected"),
    }];
    let a6 = Action::Batch(b2);
    step(&m, 6, a6.clone()).await.unwrap();
    let p1 = Published {
        strict_delta: true,
        identity: s.identity,
        sequence: 4,
        round: 0,
        manifest: [7; 32],
        through: BTreeMap::from([(m.group.uuid, 6)]),
    };
    step(&m, 7, Action::Protect(p1.clone())).await.unwrap();

    // Write another Tenant 2 row (still unpublished/held!) then immediately DropTenant(2).
    let mut b3 = batch(3);
    b3.tenant = 2;
    b3.timestamp = 105;
    b3.writes = vec![WriteOp::Put {
        key: t2_k2.clone(),
        value: B::from_static(b"t2-unprotected"),
    }];
    let a8 = Action::Batch(b3);
    step(&m, 8, a8.clone()).await.unwrap();

    let a9 = Action::DropTenant {
        tenant: 2,
        ts: 111,
        round: 1,
    };
    let ResultData::DroppedTenant { at: drop_at, .. } = step(&m, 9, a9.clone()).await.unwrap()
    else {
        panic!("expected DroppedTenant");
    };
    assert_eq!(drop_at.index, 9);

    // Before Protect: Strict holds index 8 and 9 pending, and strict_window selects them incrementally.
    assert!(m.waiting_for_publication(111));
    assert!(m.checkpoint(pos(&m, 9)).await.unwrap().is_none());
    let win = m.strict_window(6, 1).unwrap();
    assert!(!win.needs_cut);
    assert_eq!(win.len(), 2);
    let sel = strict::select(&BTreeMap::from([(m.group.id, win)]), None).unwrap();
    assert_eq!(sel.ends[&m.group.id], (pos(&m, 9), 4));
    m.strict_target(6, 1, pos(&m, 9), 4).unwrap();

    // Apply Protect covering index 9 -> exposes write@8 then drop@9 in order!
    let p2 = Published {
        strict_delta: true,
        identity: s.identity,
        sequence: 5,
        round: 0,
        manifest: [9; 32],
        through: BTreeMap::from([(m.group.uuid, 9)]),
    };
    step(&m, 10, Action::Protect(p2.clone())).await.unwrap();
    assert!(!m.waiting_for_publication(u64::MAX));
    assert_eq!(m.tenant_storage_bytes(2), 0);
    assert!(m.tenant_storage_bytes(3) > 0);
    assert_eq!(m.view().get_raw(&t2_k1, 111).await.unwrap(), None);
    assert_eq!(m.view().get_raw(&t2_k2, 111).await.unwrap(), None);
    assert_eq!(
        m.view().get_raw(&t3_k1, 111).await.unwrap().unwrap(),
        b"t3-protected".as_slice()
    );
    assert_eq!(
        audit_archive(&BTreeMap::from([(m.group.id, m.clone())]), None).unwrap(),
        (0, 0)
    );

    // Offline S3 DR replay on fresh Strict DataMachine reproduces the drop without resurrecting Tenant 2!
    let replayed = machine(&s, store).await;
    init(&s, &replayed).await;
    step(&replayed, 3, Action::Activate { decision: act }).await.unwrap();
    step(&replayed, 4, protect(&replayed, 3)).await.unwrap();
    step(&replayed, 5, a5).await.unwrap();
    step(&replayed, 6, a6).await.unwrap();
    step(&replayed, 7, Action::Protect(p1)).await.unwrap();
    step(&replayed, 8, a8).await.unwrap();
    step(&replayed, 9, a9).await.unwrap();
    replayed.expose_restored(&p2).unwrap();
    assert_eq!(
        audit_archive(&BTreeMap::from([(replayed.group.id, replayed.clone())]), None).unwrap(),
        (0, 0)
    );
    assert_eq!(
        replayed.audit_view().await.unwrap(),
        m.audit_view().await.unwrap()
    );
    assert_eq!(replayed.view().get_raw(&t2_k1, 111).await.unwrap(), None);
    assert_eq!(replayed.view().get_raw(&t2_k2, 111).await.unwrap(), None);
    assert_eq!(
        replayed.view().get_raw(&t3_k1, 111).await.unwrap().unwrap(),
        b"t3-protected".as_slice()
    );

    // Crash-recovery / retry safety in Mode::Strict after a full DR cut advances to round 2:
    // retrying Action::DropTenant(2) in round 2 MUST return an already-protected position
    // (`cursor.protected_index >= at.index`) with ZERO new strict journal marks so callers do
    // not hang in `wait_strict_protected`.
    let cut = crate::backup::Cut {
        identity: s.identity,
        at: Position {
            group: m.meta,
            index: 10,
            term: 1,
        },
        round: 1,
        timestamp: 200,
        layout: 1,
        schema: 1,
        groups: BTreeMap::from([(m.group.id, m.group.uuid)]),
    };
    step(&m, 11, Action::Close(cut.clone())).await.unwrap();
    step(&m, 12, Action::Seal(cut)).await.unwrap();
    let p_full = Published {
        strict_delta: false,
        identity: s.identity,
        sequence: 6,
        round: 1,
        manifest: [11; 32],
        through: BTreeMap::from([(m.group.uuid, 12)]),
    };
    step(&m, 13, Action::Protect(p_full)).await.unwrap();
    assert_eq!(m.cursor().round, 2);
    let ResultData::DroppedTenant {
        at: retry_at,
        cursor: retry_cur,
    } = step(
        &m,
        14,
        Action::DropTenant {
            tenant: 2,
            ts: 205,
            round: 2,
        },
    )
    .await
    .unwrap()
    else {
        panic!("expected idempotent DroppedTenant in round 2");
    };
    assert!(
        retry_cur.protected_index >= retry_at.index,
        "idempotent retry of already-exposed Strict drop must satisfy protected_index ({}) >= at.index ({})",
        retry_cur.protected_index,
        retry_at.index
    );
    let w_r2 = m.strict_window(12, 2).unwrap();
    assert!(
        w_r2.is_empty(),
        "idempotent retry in round 2 must NOT record any new strict mark"
    );
}
