#[path = "../../simpledb-server/tests/support/native.rs"]
mod support;
use simpledb_common::{
    DbError,
    codec::NS_TENANT,
    native::{Mode, Published},
};
use simpledb_router::native::{Changes, Replay, TxnRouter};
use simpledb_server::{
    internal_dist::native::visible,
    native::{Cluster, DataRead, DataReply},
};
use simpledb_storage::{
    WriteOp,
    engine::native::transaction::{Protocol, Status, Step},
};
use std::{collections::BTreeMap, time::Duration};
use support::{real_cluster, teardown};
use tokio::time::{sleep, timeout};

fn tkey(name: impl AsRef<[u8]>) -> bytes::Bytes {
    let suffix = name.as_ref();
    let mut v = Vec::with_capacity(9 + suffix.len());
    v.push(NS_TENANT);
    v.extend_from_slice(&1u64.to_be_bytes());
    v.extend_from_slice(suffix);
    bytes::Bytes::from(v)
}

fn ops(value: &str) -> Changes {
    [2, 3, 4]
        .into_iter()
        .map(|g| {
            (
                g,
                vec![WriteOp::Put {
                    key: tkey(format!("key-{g}")),
                    value: value.to_owned().into(),
                }],
            )
        })
        .collect()
}
async fn check(c: &Cluster, v: &str) {
    timeout(Duration::from_secs(15), async {
        loop {
            let mut hits = 0;
            for g in [2, 3, 4] {
                if let Ok(DataReply::Point(Some((_, raw)))) = c
                    .read_group(
                        g,
                        DataRead::Point {
                            key: tkey(format!("key-{g}")),
                            ts: None,
                        },
                    )
                    .await
                    && raw == v
                {
                    hits += 1;
                }
            }
            if hits == 3 {
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .unwrap();
}

// The low-level coordinator test issues one particular prewrite and decision
// without the SQL path's retry loop. Start each scenario after the preceding
// round has actually been published, even on slow test disks.
async fn after_publication(c: &Cluster) -> simpledb_server::native::Snapshot {
    timeout(Duration::from_secs(25),async {
        loop{
            let mut ready=true;
            for group in [2,3,4]{
                ready &= matches!(c.read_group(group,DataRead::Progress).await,
                    Ok(DataReply::Progress(_,f)) if f.closing.is_none() && f.protected_index>=f.last_business);
            }
            if ready && let Ok(s)=c.snapshot(0,None,false).await && !s.ticket.sealing {return s}
            sleep(Duration::from_millis(40)).await;
        }
    }).await.unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires isolated MinIO"]
async fn primary_recovery_before_and_after_decision_and_replay() {
    let (root, s, mut nodes) =
        support::configured(Mode::Balanced, |s| s.dr.interval_ms = 850).await;
    let mut router = TxnRouter::new(nodes[&1].cluster.clone());
    let other = nodes[&2].cluster.clone();
    let snap = router.cluster.snapshot(0, None, false).await.unwrap();
    let writes = ops("aborted");
    let tx = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
    assert_eq!(tx.protocol, Protocol::Async);
    let all = router
        .cluster
        .prepare_transaction(&tx, writes.clone())
        .await
        .unwrap();
    let mut missing = all.clone();
    missing.remove(&3);
    assert!(other.decide_primary(&tx, missing).await.is_err());
    let mut corrupt = all.clone();
    corrupt.get_mut(&4).unwrap().applied.digest[0] ^= 1;
    assert!(other.decide_primary(&tx, corrupt).await.is_err());
    // Coordinator stops without a primary decision. Another node resolves by a
    // mutually exclusive primary abort command, never by inspecting the clock alone.
    let pending = other.lookup_internal(3, tx.id).await.unwrap().unwrap();
    other
        .reconcile_transaction(pending, tx.resolve_after_ms)
        .await
        .unwrap();
    let abort = other.lookup_decision(2, tx.id).await.unwrap();
    assert!(abort.verdict.commit.is_none());
    assert!(
        other
            .transaction_step(
                2,
                Step::Decide {
                    plan: tx.clone(),
                    commit: Some(snap.ts + 101),
                    prepared: all
                }
            )
            .await
            .is_err()
    );
    let old = other
        .start_participant(3, &tx, writes[&3].clone())
        .await
        .unwrap();
    assert_eq!(old.verdict().unwrap().commit, None);
    drop(snap);
    let snap = after_publication(&other).await;
    router.config.async_commit = false;
    let writes = ops("committed");
    let p = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
    let all = router
        .cluster
        .prepare_transaction(&p, writes)
        .await
        .unwrap();
    let verdict = router.cluster.decide_primary(&p, all).await.unwrap();
    assert!(verdict.commit.is_some());
    drop(snap);
    drop(router);
    nodes.remove(&1).unwrap().shutdown().await;
    check(&other, "committed").await;
    let proof = other.lookup_decision(2, p.id).await.unwrap();
    assert_eq!(proof.verdict, verdict);
    assert_eq!(other.abort_primary(&p).await.unwrap(), verdict);
    nodes.insert(
        1,
        simpledb_server::native::start(support::config(&s, &root, 1, false))
            .await
            .unwrap(),
    );
    let router = TxnRouter::new(other.clone());
    let r = Replay::new(1, "actor", "repeat", "/v1/query", "db", "", b"one");
    let snapshot = after_publication(&other).await;
    assert!(r.lookup(&router, &snapshot).await.unwrap().is_none());
    let owner = router.owner(r.bucket).await.unwrap();
    let write = BTreeMap::from([(owner, vec![r.mutation(b"original", 0)])]);
    let plan = router.plan(&snapshot, 1, owner, vec![1], &write).unwrap();
    assert_eq!(plan.protocol, Protocol::One);
    let result = router
        .commit(&plan, write.clone(), Duration::from_secs(10))
        .await
        .unwrap();
    let again = router
        .commit(&plan, write, Duration::from_secs(10))
        .await
        .unwrap();
    assert_eq!(result.verdict, again.verdict);
    let alt = TxnRouter::new(nodes[&3].cluster.clone());
    let snapshot = after_publication(&alt.cluster).await;
    assert_eq!(
        r.lookup(&alt, &snapshot).await.unwrap().unwrap().1,
        "original"
    );
    let mismatch = Replay::new(1, "actor", "repeat", "/v1/query", "db", "", b"two");
    assert!(matches!(
        mismatch.lookup(&alt, &snapshot).await,
        Err(DbError::WriteConflict(_))
    ));
    let writes = ops("async");
    let plan = router.plan(&snapshot, 1, 2, vec![1], &writes).unwrap();
    let decision = router
        .commit(&plan, writes, Duration::from_secs(10))
        .await
        .unwrap();
    assert!(decision.verdict.commit.is_some());
    check(&other, "async").await;
    teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires isolated MinIO"]
async fn strict_internal_evidence_never_authorizes_incomplete_client_results() {
    let (root, s, nodes) = real_cluster(Mode::Strict).await;
    let r = TxnRouter::new(nodes[&1].cluster.clone());
    let c = &r.cluster;
    let snapshot = c.snapshot(0, None, false).await.unwrap();
    let w = ops("held");
    let p = r.plan(&snapshot, 1, 2, vec![1], &w).unwrap();
    assert_eq!(p.protocol, Protocol::Two);
    let receipts = c.prepare_transaction(&p, w).await.unwrap();
    let v = c.decide_primary(&p, receipts).await.unwrap();
    assert!(visible(Mode::Strict, &v, None).is_err());
    let mut proof = Published {
        strict_delta: false,
        identity: s.identity,
        sequence: 2,
        round: p.round,
        manifest: [2; 32],
        through: BTreeMap::from([(v.applied.position.group, v.applied.position.index)]),
    };
    assert!(visible(Mode::Strict, &v, Some(&proof)).is_err());
    for pr in v.prepared.values() {
        proof
            .through
            .entry(pr.applied.position.group)
            .or_insert(pr.applied.position.index);
    }
    assert!(
        visible(Mode::Strict, &v, Some(&proof))
            .unwrap()
            .protection
            .is_some()
    );
    c.complete_secondaries(&v).await.unwrap();
    let Status::Final { complete, .. } = c.lookup_internal(2, p.id).await.unwrap().unwrap() else {
        panic!()
    };
    assert!(complete);
    let result = c
        .wait_for_decision(&v, Duration::from_secs(10))
        .await
        .unwrap();
    let protected = result.protection.unwrap();
    assert!(protected.strict_delta);
    assert_eq!(protected.round + 1, p.round);
    assert_eq!(c.lookup_decision(p.primary, p.id).await.unwrap().verdict, v);
    check(c, "held").await;
    let rebuilt = simpledb_server::native::replay_archive(s).await.unwrap();
    assert!(rebuilt.manifest.strict.as_ref().unwrap().is_empty());
    for g in [2, 3, 4] {
        assert_eq!(
            rebuilt.groups[&g]
                .transaction_status(p.id)
                .unwrap()
                .verdict(),
            Some(&v)
        );
    }
    teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires isolated MinIO"]
async fn pipeline_keeps_conflicts_ordered_and_returns_the_original_lsn() {
    for mode in [Mode::Balanced, Mode::Strict] {
        let (root, _, nodes) = support::configured(mode, |s| s.dr.interval_ms = 950).await;
        let src = &nodes[&1].cluster;
        let id = src.net.peer(2).unwrap().status().leader;
        let c = &nodes[&id].cluster;
        let router = TxnRouter::new(c.clone());
        let snapshot = after_publication(c).await;
        let mut plans = Vec::new();
        for i in 0..48 {
            let key = if i % 3 == 0 {
                tkey("collision")
            } else {
                tkey(format!("free-{i}"))
            };
            let ops = vec![WriteOp::Put {
                key,
                value: format!("v-{i}").into(),
            }];
            let p = router
                .plan(
                    &snapshot,
                    1,
                    2,
                    vec![1],
                    &BTreeMap::from([(2, ops.clone())]),
                )
                .unwrap();
            plans.push((p, ops));
        }
        let mut pending = Vec::new();
        for (plan, ops) in &plans {
            pending.push(c.start_participant(2, plan, ops.clone()));
        }
        let mut received = futures::future::join_all(pending).await;
        // A real archive worker may close the round during the burst. Carry
        // only pre-dispatch rejections forward, preserving the read snapshot.
        for _ in 0..3 {
            let stale: Vec<_> = received
                .iter()
                .enumerate()
                .filter_map(|(i, r)| match r {
                    Err(DbError::ServerBusy(msg)) if msg == "stale recovery round" => Some(i),
                    _ => None,
                })
                .collect();
            if stale.is_empty() {
                break;
            }
            let next = after_publication(c).await;
            for i in stale {
                let (p, ops) = &mut plans[i];
                assert!(c.lookup_internal(2, p.id).await.unwrap().is_none());
                p.round = next.ticket.round;
                p.guard = next.ticket.guard;
                received[i] = c.start_participant(2, p, ops.clone()).await;
            }
        }
        let mut winners = Vec::new();
        let mut successful = Vec::new();
        for (i, r) in received.iter().enumerate() {
            if let Ok(Status::Final {
                lsn,
                local,
                verdict,
                ..
            }) = r
            {
                if i % 3 == 0 {
                    winners.push(i)
                }
                successful.push((local.position.index, *lsn, verdict.commit.unwrap(), i));
            } else {
                assert!(i % 3 == 0, "unexpected result {r:?}");
            }
        }
        assert_eq!(winners.len(), 1);
        assert_eq!(successful.len(), 33);
        successful.sort();
        for pair in successful.windows(2) {
            assert!(pair[0].0 <= pair[1].0 && pair[0].1 + 1 == pair[1].1 && pair[0].2 < pair[1].2);
        }
        let measured = c.info().pipelines[&2];
        if c.baseline.write {
            assert_eq!(measured.peak_width, 1)
        } else {
            assert!((2..=64).contains(&measured.peak_width));
        }
        let proof = after_publication(c).await;
        // Reverse the completion/retry order. No duplicate LSN or new application.
        for &(_, _, _, i) in successful.iter().rev() {
            let (p, ops) = &plans[i];
            let repeated = c.start_participant(2, p, ops.clone()).await.unwrap();
            assert_eq!(&repeated, received[i].as_ref().unwrap());
            let DataReply::Point(Some((_, v))) = c
                .read_group(
                    2,
                    DataRead::Point {
                        key: ops[0].key().clone(),
                        ts: None,
                    },
                )
                .await
                .unwrap()
            else {
                panic!("missing key {i}")
            };
            assert_eq!(v, format!("v-{i}"));
        }
        assert_eq!(c.local_machine(2).unwrap().cursor().lsn, 33);
        eprintln!(
            "{mode:?} {measured:?} {}",
            c.net.peer(2).unwrap().status().counters.peak_pending
        );
        drop((proof, snapshot, router));
        teardown(root, nodes).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires private SIMPLEDB_TEST_S3 and prepare,double,point"]
async fn disjoint_successors_preserve_pinned_points_and_remote_read_after_write() {
    use simpledb_storage::engine::native::PointVersion;
    let (root, _, nodes) = support::configured(Mode::Balanced, |s| s.dr.interval_ms = 950).await;
    let id = nodes[&1].cluster.net.peer(2).unwrap().status().leader;
    let c = &nodes[&id].cluster;
    let other = &nodes[&(id % 3 + 1)].cluster;
    assert!(c.optimizations.double && c.optimizations.point && !c.baseline.write);
    let router = TxnRouter::new(c.clone());
    let remote = after_publication(other).await;
    let snapshot = after_publication(c).await;
    assert_ne!(remote.instance, snapshot.instance);
    use simpledb_common::codec;
    let row = |i: u64| codec::encode_row_key_from_pk_bytes(1, 7, &i.to_be_bytes());
    let key = row(0);
    assert_eq!(
        c.small_point(2, &snapshot, key.clone()).await.unwrap(),
        Some(PointVersion::Missing)
    );
    let mut requests = Vec::new();
    for i in 0..96 {
        let mut writes = vec![WriteOp::Put {
            key: row(i),
            value: format!("v-{i}").into(),
        }];
        if c.optimizations.guarded {
            writes.push(WriteOp::Put {
                key: codec::encode_idem_key(1, &codec::tx_receipt_idem_key(&format!("{i:032x}"))),
                value: codec::encode_idem_value(12345, b"OK"),
            });
        }
        let plan = router
            .plan(
                if i % 2 == 0 { &snapshot } else { &remote },
                1,
                2,
                vec![7],
                &BTreeMap::from([(2, writes.clone())]),
            )
            .unwrap();
        requests.push((plan, writes));
    }
    // Submit the burst directly to one D leader to avoid depending on the
    // SQL client's receipt placement and on clock windows lining up by chance.
    let writes = futures::future::join_all(requests.iter().map(|(p, w)| async move {
        if !c.optimizations.guarded {
            return c.start_participant(2, p, w.clone()).await;
        }
        let absent = w[0].key().clone();
        let (decision, _) = c
            .commit_statement(p, BTreeMap::from([(2, w.clone())]), false, Some(absent))
            .await?;
        assert_eq!(decision.plan.id, p.id);
        Ok(c.local_machine(2)?.transaction_status(p.id).unwrap())
    }));
    let pinned = async {
        // Let the writer admit at least one successor before taking read priority.
        let _ = timeout(Duration::from_millis(400), async {
            while c.info().pipelines[&2].successors == 0 {
                sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
        for _ in 0..4 {
            assert_eq!(
                c.small_point(2, &snapshot, key.clone()).await.unwrap(),
                Some(PointVersion::Missing)
            );
        }
    };
    let (results, ()) = tokio::join!(writes, pinned);
    let mut committed = Vec::new();
    for result in results {
        let Status::Final {
            lsn,
            local,
            verdict,
            ..
        } = result.unwrap()
        else {
            panic!("single participant not decided")
        };
        committed.push((local.position.index, lsn, verdict.commit.unwrap()));
    }
    committed.sort();
    for pair in committed.windows(2) {
        assert!(pair[0].0 <= pair[1].0 && pair[0].1 + 1 == pair[1].1 && pair[0].2 < pair[1].2);
    }
    let measured = c.info().pipelines[&2];
    eprintln!("disjoint {measured:?}");
    assert!(measured.successors > 0 && measured.peak_inflight_batches == 2);
    if c.optimizations.guarded {
        assert!(measured.guarded >= measured.successor_entries && measured.successor_entries > 0);
    }
    assert_eq!(c.local_machine(2).unwrap().cursor().lsn, 96);
    let fresh = other
        .snapshot(committed.last().unwrap().2, None, false)
        .await
        .unwrap();
    assert_eq!(
        other
            .small_point(2, &fresh, key.clone())
            .await
            .unwrap()
            .unwrap()
            .row()
            .unwrap()
            .1,
        "v-0"
    );
    assert_eq!(
        c.small_point(2, &snapshot, key).await.unwrap(),
        Some(PointVersion::Missing)
    );
    drop((fresh, snapshot, remote, router));
    teardown(root, nodes).await;
}
