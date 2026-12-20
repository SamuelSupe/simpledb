#[path = "../../simpledb-server/tests/support/native.rs"]
mod support;
use bytes::Bytes;
use simpledb_common::{
    DbError,
    native::{META, Mode},
};
use simpledb_router::native::TxnRouter;
use simpledb_server::native::{Cluster, DataRead, DataReply, replay_archive};
use simpledb_storage::{StorageEngine, WriteOp};
use std::{collections::BTreeMap, process::Command, time::Duration};
use tokio::time::{sleep, timeout};

struct Pause(u32);
impl Pause {
    fn suspend() -> Self {
        let pid = std::env::var("SIMPLEDB_DISPOSABLE_MINIO_PID")
            .expect("isolated MinIO child PID")
            .parse::<u32>()
            .unwrap();
        assert!(pid > 1);
        let exe = std::fs::read_link(format!("/proc/{pid}/exe")).unwrap();
        assert_eq!(exe.file_name().unwrap(), "minio");
        assert!(
            Command::new("kill")
                .args(["-STOP", &pid.to_string()])
                .status()
                .unwrap()
                .success()
        );
        Self(pid)
    }
}
impl Drop for Pause {
    fn drop(&mut self) {
        let _ = Command::new("kill")
            .args(["-CONT", &self.0.to_string()])
            .status();
    }
}
async fn write(
    c: &TxnRouter,
    id: u64,
    k: &'static str,
    v: Bytes,
) -> simpledb_common::DbResult<u64> {
    let snap = c.cluster.snapshot(0, None, false).await?;
    let w = BTreeMap::from([(
        id,
        vec![WriteOp::Put {
            key: k.into(),
            value: v,
        }],
    )]);
    let p = c.plan(&snap, 1, id, vec![id], &w)?;
    Ok(c.commit(&p, w, Duration::from_secs(4))
        .await?
        .verdict
        .commit
        .unwrap())
}
async fn wait_round(c: &Cluster, round: u64) {
    timeout(Duration::from_secs(25), async {
        loop {
            if let Ok(r) = c.recovery().await
                && r.active.is_some_and(|p| p.round >= round)
            {
                return;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
}
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires private SIMPLEDB_TEST_S3 and SIMPLEDB_NATIVE_OPTIMIZATIONS=preupload,shadow_cut"]
async fn staged_prefix_remains_unpublished_until_seal_and_replays_with_tail() {
    let (root, s, nodes) = support::configured(Mode::Balanced, |s| {
        // This test controls both seals. An automatic cut during the S3 replay
        // would close the very round whose staged prefix and tail we compare.
        s.dr.interval_ms = 60_000;
    })
    .await;
    let leader = |group| {
        nodes
            .values()
            .find(|n| {
                n.cluster
                    .net
                    .peer(group)
                    .is_some_and(|p| p.status().is_leader())
            })
            .unwrap()
            .cluster
            .clone()
    };
    let meta = leader(META);
    let data = leader(2);
    assert!(data.optimizations.preupload);
    let router = TxnRouter::new(nodes[&3].cluster.clone());
    write(&router, 2, "prime", "ready".into()).await.unwrap();
    let before = meta.publish_round(true).await.unwrap();
    let first = write(&router, 2, "staged", "first".into()).await.unwrap();
    let changed = data.local_machine(2).unwrap().cursor().last_business;
    timeout(Duration::from_secs(5), async {
        loop {
            if data
                .archive_metrics()
                .staged_through
                .get(&2)
                .is_some_and(|i| *i >= changed)
            {
                break;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let anchor = replay_archive(s.clone()).await.unwrap();
    assert_eq!(anchor.proof().unwrap(), before);
    let last = write(&router, 2, "staged", "last".into()).await.unwrap();
    let published = meta.publish_round(true).await.unwrap();
    assert!(published.sequence > before.sequence);
    assert!(data.archive_metrics().reused_blocks > 0);
    let restored = replay_archive(s.clone()).await.unwrap();
    assert_eq!(restored.proof().unwrap(), published);
    let view = restored.groups[&2].view();
    for (ts, value) in [(first, "first"), (last, "last")] {
        assert_eq!(view.get_raw(b"staged", ts).await.unwrap().unwrap(), value);
    }
    assert!(meta.optimizations.shadow_cut);
    // A local D follower may still be installing Protect. Wait for its
    // replicated progress before asking the M node to attest the cut.
    timeout(Duration::from_secs(5), async {
        while (2..=4)
            .any(|id| meta.local_machine(id).unwrap().cursor().publication < published.sequence)
        {
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap();
    let before_shadow = meta.recovery().await.unwrap();
    let from = anchor.manifest.pieces[&2].position;
    let through = restored.manifest.pieces[&2].position;
    let caller = nodes
        .values()
        .find(|n| !n.cluster.net.peer(2).unwrap().status().is_leader())
        .unwrap();
    let DataReply::ArchiveWitness(w) = caller
        .cluster
        .read_group(2, DataRead::ArchiveWitness { from, through })
        .await
        .unwrap()
    else {
        panic!("expected a remote range witness")
    };
    assert_eq!((w.from, w.through), (from, through));
    assert!(w.protected >= through.index);
    assert_eq!(meta.verify_shadow_cut().await.unwrap(), published.sequence);
    let metrics = meta.archive_metrics();
    assert_eq!(metrics.shadow_safe_ts, restored.manifest.safe_ts);
    assert_eq!(metrics.shadow_groups.len(), published.through.len());
    assert!(metrics.shadow_transactions >= 3);
    for (&id, piece) in &restored.manifest.pieces {
        let f = &metrics.shadow_groups[&id];
        assert_eq!(f.uploaded, piece.position.index);
        assert!(f.applied >= f.uploaded && f.protected >= f.uploaded);
        assert_eq!(f.safe_ts, restored.manifest.safe_ts);
    }
    let after_shadow = meta.recovery().await.unwrap();
    assert_eq!(before_shadow.active, after_shadow.active);
    assert_eq!(before_shadow.safe_ts, after_shadow.safe_ts);
    assert_eq!(before_shadow.baseline, after_shadow.baseline);
    assert_eq!(replay_archive(s.clone()).await.unwrap().head, restored.head);
    // A base rollover has no independent interval to verify. Keep the last
    // proven frontier even though the official sequence is now higher.
    let base = meta.roll_base().await.unwrap();
    assert!(base.sequence > published.sequence);
    assert!(meta.verify_shadow_cut().await.is_err());
    assert_eq!(meta.archive_metrics().shadow_sequence, published.sequence);
    drop(router);
    drop(data);
    drop(meta);
    support::teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "exclusively owns an isolated MinIO process"]
async fn ordered_cut_stall_bounded_debt_and_diskless_replay() {
    let (root, s, nodes) = support::configured(Mode::Balanced, |s| {
        s.dr.interval_ms = 5_000;
        s.dr.max_unprotected_bytes = 32 << 10;
    })
    .await;
    let leader = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap()
        .cluster
        .clone();
    let router = TxnRouter::new(nodes[&2].cluster.clone());
    let before = leader.recovery().await.unwrap();
    let paused = Pause::suspend();
    let a = write(&router, 2, "A", "first".into()).await.unwrap();
    let round1 = tokio::spawn({
        let leader = leader.clone();
        async move { leader.publish_round(true).await }
    });
    timeout(Duration::from_secs(8), async {
        loop {
            if leader
                .recovery()
                .await
                .unwrap()
                .closing
                .is_some_and(|p| p.seals.len() == 3)
            {
                break;
            }
            sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .unwrap();
    let b = write(&router, 3, "B", "later".into()).await.unwrap();
    assert!(b > a);
    let frozen = leader.recovery().await.unwrap();
    assert_eq!(frozen.active, before.active);
    assert_eq!(frozen.safe_ts, before.safe_ts);
    assert!(matches!(
        write(&router, 4, "big", vec![0; 40 << 10].into()).await,
        Err(DbError::ServerBusy(_))
    ));
    let DataReply::Progress(_, f) = leader.read_group(3, DataRead::Progress).await.unwrap() else {
        panic!()
    };
    assert!(f.debt > 0 && f.visible_lsn > f.protected_lsn);
    drop(paused);
    round1.await.unwrap().unwrap();
    wait_round(&leader, 1).await;
    let partial = replay_archive(s.clone()).await.unwrap();
    let val = |id: u64| partial.groups[&id].view();
    let first = val(2);
    let second = val(3);
    assert_eq!(
        first.get_raw(b"A", first.limit()).await.unwrap().unwrap(),
        "first"
    );
    if partial.manifest.round == 1 {
        assert!(
            second
                .get_raw(b"B", second.limit())
                .await
                .unwrap()
                .is_none()
        );
    }
    println!(
        "first readable round={} A_lsn={} B_lsn={} bytes={}",
        partial.manifest.round,
        partial.groups[&2].cursor().lsn,
        partial.groups[&3].cursor().lsn,
        partial.replay_bytes
    );
    leader.publish_round(true).await.unwrap();
    wait_round(&leader, 2).await;
    let delta = replay_archive(s.clone()).await.unwrap();
    assert!(delta.replay_bytes > 0);
    assert_eq!(
        delta.groups[&3]
            .view()
            .get_raw(b"B", b)
            .await
            .unwrap()
            .unwrap(),
        "later"
    );
    let baseline = leader.roll_base().await.unwrap();
    let compact = replay_archive(s.clone()).await.unwrap();
    assert!(compact.manifest.base && compact.replay_bytes == 0);
    for n in nodes.values() {
        n.cluster.compact_published().await.unwrap();
    }
    for (id, piece) in &compact.manifest.pieces {
        let peer = leader.net.peer(*id).unwrap();
        timeout(Duration::from_secs(5), async {
            while peer.status().snapshot < piece.position.index {
                sleep(Duration::from_millis(30)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(peer.status().snapshot, piece.position.index);
    }
    assert_eq!(baseline.through, delta.proof().unwrap().through);
    let final_ts = write(&router, 4, "C", "tail".into()).await.unwrap();
    leader.publish_round(true).await.unwrap();
    wait_round(&leader, 3).await;
    let final_r = leader.recovery().await.unwrap();
    assert!(final_r.closing.is_none());
    drop(router);
    drop(leader);
    for node in nodes.into_values() {
        node.shutdown().await;
    }
    let mut restarted = BTreeMap::new();
    for id in 1..=3 {
        restarted.insert(
            id,
            simpledb_server::native::start(support::config(&s, &root, id, false))
                .await
                .unwrap(),
        );
    }
    let probe = &restarted[&3].cluster;
    wait_round(probe, 3).await;
    timeout(Duration::from_secs(22), async {
        loop {
            if let Ok(DataReply::Point(Some((_, v)))) = probe
                .read_group(
                    4,
                    DataRead::Point {
                        key: "C".into(),
                        ts: None,
                    },
                )
                .await
                && v == "tail"
            {
                break;
            }
            sleep(Duration::from_millis(80)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(probe.recovery().await.unwrap().active, final_r.active);
    support::teardown(root, restarted).await;
    let rebuilt = replay_archive(s.clone()).await.unwrap();
    assert_eq!(rebuilt.proof().unwrap(), final_r.active.unwrap());
    for (id, key, value) in [(2, "A", "first"), (3, "B", "later"), (4, "C", "tail")] {
        let view = rebuilt.groups[&id].view();
        assert_eq!(
            view.get_raw(key.as_bytes(), view.limit().min(final_ts))
                .await
                .unwrap()
                .unwrap(),
            value
        );
    }
    println!(
        "diskless replay sequence={} round={} bytes={}",
        rebuilt.head.sequence, rebuilt.manifest.round, rebuilt.replay_bytes
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires isolated MinIO"]
async fn no_publication_if_an_idle_group_cannot_supply_a_witness() {
    let (root, s, nodes) = support::real_cluster(Mode::Balanced).await;
    let c = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap()
        .cluster
        .clone();
    let before = c.recovery().await.unwrap();
    for id in [1, 2, 3] {
        nodes[&id].cluster.net.peer(4).unwrap().shutdown().await;
    }
    let router = TxnRouter::new(c.clone());
    write(&router, 2, "A", "fresh".into()).await.unwrap();
    write(&router, 3, "B", "dependent".into()).await.unwrap();
    assert!(
        timeout(Duration::from_secs(10), c.publish_round(true))
            .await
            .unwrap()
            .is_err()
    );
    let read = c.recovery().await.unwrap();
    assert_eq!(read.active, before.active);
    assert_eq!(read.safe_ts, before.safe_ts);
    let rebuilt = replay_archive(s).await.unwrap();
    assert_eq!(rebuilt.manifest.round, 0);
    assert_eq!(
        (
            rebuilt.groups[&2].cursor().lsn,
            rebuilt.groups[&3].cursor().lsn
        ),
        (0, 0)
    );
    drop(c);
    drop(router);
    support::teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "exclusively owns an isolated MinIO process"]
async fn strict_open_prepare_then_independent_write_and_private_decision() {
    use simpledb_storage::engine::native::transaction::Protocol;
    let (root, s, nodes) = support::real_cluster(Mode::Strict).await;
    let c = nodes[&2].cluster.clone();
    let router = TxnRouter::new(c.clone());
    let snap = c.snapshot(0, None, false).await.unwrap();
    let writes = BTreeMap::from_iter([2, 3, 4].map(|id| {
        (
            id,
            vec![WriteOp::Put {
                key: format!("X-{id}").into(),
                value: "complete".into(),
            }],
        )
    }));
    let mut plan = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
    plan.resolve_after_ms += 120_000;
    assert_eq!(plan.protocol, Protocol::Two);
    c.start_participant(2, &plan, writes[&2].clone())
        .await
        .unwrap();
    let y = write(&router, 2, "Y", "independent".into()).await.unwrap();
    let partial = replay_archive(s.clone()).await.unwrap();
    let open = partial.manifest.strict.as_ref().unwrap();
    assert_eq!(open.len(), 1);
    assert_eq!(open[&(2, plan.id)].primary, 2);
    assert_eq!(partial.manifest.round, 0);
    assert_eq!(partial.manifest.safe_ts, 0);
    let d = partial.groups[&2].view();
    assert_eq!(d.get_raw(b"Y", y).await.unwrap().unwrap(), "independent");
    assert!(d.get_raw(b"X-2", y).await.unwrap().is_none());

    let pause = Pause::suspend();
    let all = c.prepare_transaction(&plan, writes.clone()).await.unwrap();
    let v = timeout(Duration::from_secs(3), c.decide_primary(&plan, all))
        .await
        .unwrap()
        .unwrap();
    assert!(v.commit.is_some());
    c.complete_secondaries(&v).await.unwrap();
    assert!(matches!(
        c.wait_for_decision(&v, Duration::from_millis(250)).await,
        Err(DbError::CommitOutcomeUnknown(_))
    ));
    let later = c.snapshot(0, None, false).await.unwrap();
    let again = router.plan(&later, 1, 2, vec![1], &writes).unwrap();
    assert!(matches!(
        c.start_participant(2, &again, writes[&2].clone()).await,
        Err(DbError::ServerBusy(_))
    ));
    let before = c.snapshot(0, Some(y), false).await.unwrap();
    for n in nodes.values() {
        assert!(matches!(
            n.cluster.lookup_decision(2, plan.id).await,
            Err(DbError::CommitOutcomeUnknown(_))
        ));
        for id in [2, 3, 4] {
            let state = n
                .cluster
                .read_group(
                    id,
                    DataRead::Point {
                        key: format!("X-{id}").into(),
                        ts: None,
                    },
                )
                .await
                .unwrap();
            assert!(matches!(state, DataReply::Point(None)));
            assert!(matches!(
                n.cluster.read_barrier(id, &later, vec![1]).await,
                Err(DbError::ServerBusy(_))
            ));
            n.cluster.read_barrier(id, &before, vec![1]).await.unwrap();
            // The combined row and version probe obeys the same protection
            // boundary, including when the ingress hosts no local replica.
            assert!(matches!(
                n.cluster
                    .small_point(id, &later, format!("X-{id}").into())
                    .await,
                Err(DbError::ServerBusy(_))
            ));
            assert_eq!(
                n.cluster
                    .small_point(id, &before, format!("X-{id}").into())
                    .await
                    .unwrap()
                    .unwrap()
                    .version(),
                None
            );
            if id == 2 {
                let point = n
                    .cluster
                    .small_point(2, &later, "Y".into())
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(point.row(), Some((y, "independent".into())));
            }
            // A point barrier can bypass only unrelated locks. That success
            // must not authorize a read of X or an entire scan.
            n.cluster
                .read_barrier_for(id, &later, vec![1], Some("unrelated".into()))
                .await
                .unwrap();
            assert!(matches!(
                n.cluster
                    .read_barrier_for(id, &later, vec![1], Some(format!("X-{id}").into()))
                    .await,
                Err(DbError::ServerBusy(_))
            ));
            assert!(matches!(
                n.cluster.read_barrier(id, &later, vec![1]).await,
                Err(DbError::ServerBusy(_))
            ));
        }
    }
    drop(pause);
    let proved = c
        .wait_for_decision(&v, Duration::from_secs(25))
        .await
        .unwrap();
    assert!(proved.protection.unwrap().strict_delta);
    let pinned = c.snapshot(0, None, false).await.unwrap();
    for id in [2, 3, 4] {
        // The M publication covers all acknowledged writes before every
        // D necessarily installs Protect. A narrow read must wait or return
        // that exact value. It must never see the previous version or None.
        let row = timeout(Duration::from_secs(8), async {
            loop {
                match c.small_point(id, &pinned, format!("X-{id}").into()).await {
                    Err(DbError::ServerBusy(ref m)) if m == "read waiting for publication" => {
                        sleep(Duration::from_millis(3)).await
                    }
                    result => break result.unwrap().unwrap(),
                }
            }
        })
        .await
        .unwrap();
        assert_eq!(row.row(), Some((v.commit.unwrap(), "complete".into())));
    }
    let latest = replay_archive(s.clone()).await.unwrap();
    assert!(latest.manifest.strict.as_ref().unwrap().is_empty());
    assert_eq!(latest.manifest.round, 0);
    for (id, g) in &latest.groups {
        let view = g.view();
        assert_eq!(
            view.get_raw(format!("X-{id}").as_bytes(), view.limit())
                .await
                .unwrap()
                .unwrap(),
            "complete"
        );
    }
    let leader = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap();
    // A rolling reconstruction may start on the open X prefix and must
    // extend only through that exact immutable history before publishing.
    let cfg = simpledb_common::config::ObjectStoreConfig::from_uri(&s.dr.root).unwrap();
    let repo = simpledb_storage::backup::Repository::new(
        s.clone(),
        simpledb_storage::ObjectStoreClient::new(&cfg).unwrap(),
    );
    let suffix = repo.descendants(&partial.head, &latest.head).await.unwrap();
    assert_eq!(suffix.last(), Some(&latest.manifest));
    assert_eq!(
        suffix.len() as u64,
        latest.head.sequence - partial.head.sequence
    );
    let mut invalid = partial.head.clone();
    invalid.tip.as_mut().unwrap().digest[0] ^= 1;
    assert!(repo.descendants(&invalid, &latest.head).await.is_err());
    assert!(repo.descendants(&latest.head, &partial.head).await.is_err());

    // Start on the delta itself. Even sustained Strict traffic must be
    // able to obtain a complete seal and a fresh restore base.
    let sealed = leader.cluster.roll_base().await.unwrap();
    assert_eq!(sealed.round, 1);
    assert!(!sealed.strict_delta);
    let base = replay_archive(s.clone()).await.unwrap();
    assert!(base.manifest.base);
    assert!(repo.descendants(&latest.head, &base.head).await.is_err());
    assert_eq!(base.groups[&2].cursor().visible_lsn, 2);
    support::teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires an isolated MinIO instance"]
async fn uploaded_async_prepares_do_not_decide_a_transaction_after_loss_of_meta() {
    use simpledb_common::config::ObjectStoreConfig;
    use simpledb_storage::{
        ObjectStoreClient,
        backup::Repository,
        engine::native::transaction::{Protocol, Status},
    };

    let (root, s, nodes) = support::configured(Mode::Balanced, |s| s.dr.interval_ms = 950).await;
    let c = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap()
        .cluster
        .clone();
    let router = TxnRouter::new(c.clone());
    write(&router, 2, "anchor", "prior".into()).await.unwrap();
    let published = c.publish_round(true).await.unwrap();
    let snap = c.snapshot(0, None, false).await.unwrap();
    let writes = BTreeMap::from_iter([2, 3, 4].map(|id| {
        (
            id,
            vec![WriteOp::Put {
                key: "no-decision".into(),
                value: "unpublished".into(),
            }],
        )
    }));
    let mut tx = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
    tx.resolve_after_ms += 120_000;
    assert_eq!(tx.protocol, Protocol::Async);
    let all = c.prepare_transaction(&tx, writes).await.unwrap();
    tx.validate_prepares(&all).unwrap();

    // Lose only M so D still has a quorum for an explicit rollback. Freeze
    // publication as well as TSO before staging a complete set of orphan deltas.
    for n in nodes.values() {
        n.cluster.net.peer(META).unwrap().shutdown().await;
    }
    let store = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&s.dr.root).unwrap()).unwrap();
    let repo = Repository::new(s.clone(), store);
    let staged = replay_archive(s.clone()).await.unwrap();
    assert_eq!(staged.manifest.sequence, published.sequence);
    for (&id, proof) in &all {
        let peer = nodes
            .values()
            .filter_map(|n| n.cluster.net.peer(id))
            .find(|p| p.status().is_leader())
            .unwrap();
        let prior = &staged.manifest.pieces[&id];
        let owner = &staged.manifest.owner;
        let delta = repo
            .archive(
                &peer,
                owner,
                tx.round,
                prior,
                proof.applied.position,
                prior.lsn,
            )
            .await
            .unwrap();
        let machine = &staged.groups[&id];
        repo.replay(owner, tx.round, prior, &delta, machine.as_ref())
            .await
            .unwrap();
        assert!(matches!(
            machine.transaction_status(tx.id),
            Some(Status::Prepared(ref plan, ref witness)) if plan == &tx && witness == proof
        ));
    }
    assert!(c.decide_primary(&tx, all).await.is_err());
    let aborted = c.abort_primary(&tx).await.unwrap();
    assert_eq!(aborted.commit, None);
    assert_eq!(
        c.lookup_decision(tx.primary, tx.id).await.unwrap().verdict,
        aborted
    );
    drop(staged);
    drop(snap);
    drop(router);
    drop(c);
    support::teardown(root, nodes).await;

    // The abort itself was never uploaded. Recovery gets only the accepted
    // root, despite the existence of valid, replayable prepares on every D.
    let restored = replay_archive(s).await.unwrap();
    assert_eq!(restored.manifest.sequence, published.sequence);
    for machine in restored.groups.values() {
        let view = machine.view();
        assert!(machine.transaction_status(tx.id).is_none());
        assert!(
            view.get_raw(b"no-decision", view.limit())
                .await
                .unwrap()
                .is_none()
        );
    }
    let view = restored.groups[&2].view();
    assert_eq!(
        view.get_raw(b"anchor", view.limit())
            .await
            .unwrap()
            .unwrap(),
        "prior"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "requires an isolated MinIO instance"]
async fn seal_finishes_an_orphan_without_waiting_for_ttl_and_keeps_a_prior_decision() {
    let (root, s, nodes) = support::configured(Mode::Balanced, |s| s.dr.interval_ms = 950).await;
    let c = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap()
        .cluster
        .clone();
    let router = TxnRouter::new(c.clone());
    let snap = c.snapshot(0, None, false).await.unwrap();
    let transaction = |name: &str| {
        let ops = BTreeMap::from_iter([2, 3, 4].map(|id| {
            (
                id,
                vec![WriteOp::Put {
                    key: format!("{name}-{id}").into(),
                    value: name.to_owned().into(),
                }],
            )
        }));
        let mut p = router.plan(&snap, 1, 2, vec![1], &ops).unwrap();
        p.resolve_after_ms += 120_000;
        (p, ops)
    };
    let (committed, writes) = transaction("committed");
    let (orphan, pending) = transaction("orphan");
    let (late, _) = transaction("late");
    let receipts = c.prepare_transaction(&committed, writes).await.unwrap();
    let v = c.decide_primary(&committed, receipts).await.unwrap();
    // No coordinator for the secondaries. A second transaction has a single
    // prewrite, deliberately on a group other than its primary.
    c.start_participant(3, &orphan, pending[&3].clone())
        .await
        .unwrap();
    timeout(Duration::from_secs(10), c.publish_round(true))
        .await
        .unwrap()
        .unwrap();
    // A failed start with no participant must not add a new dependency
    // after the cut. A real orphan, in contrast, needs a durable outcome.
    assert!(c.abort_primary(&late).await.is_err());
    for id in late.participants.keys() {
        assert!(c.lookup_internal(*id, late.id).await.unwrap().is_none());
    }
    let verdict = c.lookup_decision(2, orphan.id).await.unwrap();
    assert_eq!(verdict.verdict.commit, None);
    assert_eq!(c.lookup_decision(2, committed.id).await.unwrap().verdict, v);
    for (id, ops) in pending {
        let reply = c.start_participant(id, &orphan, ops).await.unwrap();
        assert_eq!(reply.verdict().unwrap().commit, None);
    }
    let rebuilt = replay_archive(s).await.unwrap();
    for (id, d) in &rebuilt.groups {
        let view = d.view();
        assert!(d.unfinished().is_empty());
        assert!(
            view.get_raw(format!("orphan-{id}").as_bytes(), view.limit())
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            view.get_raw(format!("committed-{id}").as_bytes(), view.limit())
                .await
                .unwrap()
                .unwrap(),
            "committed"
        );
    }
    drop((snap, router, c));
    support::teardown(root, nodes).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
#[ignore = "uses a private S3-compatible test bucket"]
async fn sealed_restore_copies_sst_and_discards_only_an_undecided_prewrite() {
    use simpledb_common::config::ObjectStoreConfig;
    use simpledb_server::native::{self, Isolation, inspect_archive, restore_native};
    use simpledb_storage::{ObjectStoreClient, engine::native::Action};
    use std::sync::Arc;
    use uuid::Uuid;
    let (root, s, nodes) = support::real_cluster(Mode::Strict).await;
    let c = nodes
        .values()
        .find(|n| n.cluster.net.peer(META).unwrap().status().is_leader())
        .unwrap()
        .cluster
        .clone();
    let router = TxnRouter::new(c.clone());
    let first = write(&router, 2, "sst-key", "persisted".into())
        .await
        .unwrap();
    // The Strict receipt proves that M already durably covers the write.
    // D may still be applying Protect. A manual flush must wait for the same
    // visibility boundary as the automatic flusher.
    let through = timeout(Duration::from_secs(10), async {
        loop {
            let DataReply::Progress(_, f) = c.read_group(2, DataRead::Progress).await.unwrap()
            else {
                panic!()
            };
            if f.lsn > 0
                && f.visible_lsn == f.lsn
                && f.protected_lsn == f.lsn
                && f.pending_writes == 0
            {
                return f.visible_lsn;
            }
            sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("protected write was not exposed on D");
    c.write_group(2, Action::Freeze { through }).await.unwrap();
    timeout(Duration::from_secs(15), async {
        loop {
            if let Ok(DataReply::Progress(_, p)) = c.read_group(2, DataRead::Progress).await
                && p.manifest > 0
            {
                break;
            }
            sleep(Duration::from_millis(50)).await
        }
    })
    .await
    .unwrap();
    c.publish_round(true).await.unwrap();
    let snap = c.snapshot(0, None, false).await.unwrap();
    let writes = BTreeMap::from_iter([2, 3].map(|id| {
        (
            id,
            vec![WriteOp::Put {
                key: "abandoned".into(),
                value: "never".into(),
            }],
        )
    }));
    let mut plan = router.plan(&snap, 1, 2, vec![1], &writes).unwrap();
    plan.resolve_after_ms += 120_000;
    c.start_participant(2, &plan, writes[&2].clone())
        .await
        .unwrap();
    let last = write(&router, 2, "other", "safe".into()).await.unwrap();
    drop(snap);
    drop(router);
    drop(c);
    support::teardown(root, nodes).await;
    let report = inspect_archive(&s.dr.root).await.unwrap();
    assert_eq!(report.unresolved_prepares, 1);
    let source = replay_archive(s.clone()).await.unwrap();
    let file = source.groups[&2].objects().pop().unwrap();
    let old = ObjectStoreClient::new(&ObjectStoreConfig::from_uri(&s.dr.root).unwrap()).unwrap();
    let mut next = (*support::spec()).clone();
    next.nodes.truncate(3);
    next.nodes
        .iter_mut()
        .for_each(|n| n.store_id = Uuid::new_v4());
    next.bootstrap_id = Uuid::new_v4();
    next.identity = s.identity.successor().unwrap();
    next.dr.mode = Mode::Strict;
    next.dr.root = format!(
        "{}/{}",
        std::env::var("SIMPLEDB_TEST_S3").unwrap(),
        Uuid::new_v4()
    );
    let next = Arc::new(next);
    let job = Uuid::new_v4();
    let proof = || Isolation {
        source: s.identity,
        job_id: job,
        manifest: report.manifest.clone(),
        authority: "integration test".into(),
        ingress_disabled: true,
        writers_disabled: true,
        publishers_disabled: true,
        deletes_disabled: true,
    };
    let bytes = old.get(&file.path).await.unwrap().unwrap();
    old.put(&file.path, "broken".into()).await.unwrap();
    assert!(
        restore_native(&s.dr.root, next.clone(), job, proof())
            .await
            .is_err()
    );
    old.put(&file.path, bytes).await.unwrap();
    assert_eq!(
        inspect_archive(&s.dr.root).await.unwrap().successor_job,
        None
    );
    let restored = restore_native(&s.dr.root, next.clone(), job, proof())
        .await
        .unwrap();
    assert_eq!(restored.copied_sst_bytes, file.bytes);
    old.put(&file.path, "source permanently offline".into())
        .await
        .unwrap();
    let root = std::env::temp_dir().join(Uuid::new_v4().to_string());
    let mut nodes = BTreeMap::new();
    for i in 1..=3 {
        nodes.insert(
            i,
            native::start(support::config(&next, &root, i, true))
                .await
                .unwrap(),
        );
    }
    timeout(Duration::from_secs(30), async {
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
    let rebuilt = replay_archive(next.clone()).await.unwrap();
    let d = rebuilt.groups[&2].view();
    assert_eq!(
        d.get_raw(b"sst-key", first).await.unwrap().unwrap(),
        "persisted"
    );
    assert_eq!(d.get_raw(b"other", last).await.unwrap().unwrap(), "safe");
    assert!(d.get_raw(b"abandoned", last).await.unwrap().is_none());
    assert!(rebuilt.groups[&2].unfinished().is_empty());
    let router = TxnRouter::new(nodes[&1].cluster.clone());
    let ts = write(&router, 2, "abandoned", "reused".into())
        .await
        .unwrap();
    assert!(ts >= source.head.limits.timestamp);
    drop(router);
    support::teardown(root, nodes).await;
}
