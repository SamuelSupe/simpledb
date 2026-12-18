use super::*;

fn spec() -> Arc<ClusterSpec> {
    let mut spec = ClusterSpec::parse(include_bytes!(
        "../../../../deploy/native/cluster.example.json"
    ))
    .unwrap();
    spec.dr.root = format!(
        "{}/{}",
        std::env::var("SIMPLEDB_TEST_S3").expect("private test S3 prefix"),
        Uuid::new_v4()
    );
    Arc::new(spec)
}
fn repository(spec: Arc<ClusterSpec>) -> Repository {
    let cfg = simpledb_common::config::ObjectStoreConfig::from_uri(&spec.dr.root).unwrap();
    Repository::new(spec, ObjectStoreClient::new(&cfg).unwrap())
}
fn grant(s: &ClusterSpec, term: u64) -> Authority {
    Authority {
        node: term,
        grant: Position {
            group: s.groups().next().unwrap().uuid,
            term,
            index: term * 2,
        },
    }
}
async fn build(p: &Publisher, sequence: u64, previous: Option<Blob>, batch: u64) -> Manifest {
    let mut pieces = BTreeMap::new();
    for g in p.repo().spec.groups() {
        let mut records = Vec::new();
        for n in 0..batch {
            records.extend(g.uuid.as_bytes());
            records.extend(sequence.to_be_bytes());
            records.extend(n.to_be_bytes());
            records.extend([n as u8; 224]);
        }
        let content = p.repo().put(records.into()).await.unwrap();
        let position = Position {
            group: g.uuid,
            term: 1,
            index: sequence * batch,
        };
        pieces.insert(
            g.id,
            Piece {
                position,
                first: if previous.is_none() {
                    0
                } else {
                    (sequence - 1) * batch + 1
                },
                content,
                lsn: sequence * batch,
            },
        );
    }
    Manifest {
        strict: None,
        owner: p.owner().clone(),
        sequence,
        parent: previous,
        round: sequence,
        safe_ts: sequence,
        base: sequence == 1,
        pieces,
    }
}

#[tokio::test]
#[ignore = "requires an isolated S3-compatible test bucket"]
async fn s3_head_fencing_loss_conflict_reservations_and_capacity() {
    let spec = spec();
    let repo = repository(spec.clone());
    let owner = Owner::new(&spec, Uuid::new_v4());
    let old = Publisher::acquire(repo.clone(), owner.clone(), grant(&spec, 1))
        .await
        .unwrap();
    assert!(repo.latest().await.is_err());
    let limits = Limits {
        timestamp: 1000,
        id: 1000,
    };
    let initial = build(&old, 1, None, 64).await;
    old.lose_next_reply();
    let a = old.publish(initial.clone(), limits).await.unwrap();
    let b = old
        .reserve(Limits {
            timestamp: 2000,
            id: 5,
        })
        .await
        .unwrap();
    assert_eq!(a.head.tip, b.tip);
    assert_eq!(
        (b.sequence, b.limits.id, b.limits.timestamp),
        (1, 1000, 2000)
    );
    assert_eq!(old.publish(initial, limits).await.unwrap().head, b);
    assert!(
        repo.claim(&Owner::new(&spec, Uuid::new_v4()))
            .await
            .is_err()
    );
    let new = Publisher::acquire(repo.clone(), owner.clone(), grant(&spec, 2))
        .await
        .unwrap();
    assert!(matches!(old.reserve(limits).await, Err(E::WriterFenced)));
    assert!(
        Publisher::acquire(repo.clone(), owner, grant(&spec, 1))
            .await
            .is_err()
    );
    let m = build(&new, 2, b.tip.clone(), 64).await;
    let mut competing = m.clone();
    competing.pieces.get_mut(&2).unwrap().content =
        repo.put("different candidate".into()).await.unwrap();
    let (a, b) = tokio::join!(new.publish(m, limits), new.publish(competing, limits));
    assert_ne!(a.is_ok(), b.is_ok());
    let mut head = a.or(b).unwrap().head;
    let mut reversed = build(&new, 3, head.tip.clone(), 64).await;
    reversed.safe_ts = 1;
    assert!(new.publish(reversed, limits).await.is_err());
    let mut samples = Vec::new();
    let start = Instant::now();
    for sequence in 3..=22 {
        let t = Instant::now();
        let m = build(&new, sequence, head.tip.clone(), 64).await;
        let (published, extended) = tokio::join!(
            new.publish(m, limits),
            new.reserve(Limits {
                timestamp: 3000 + sequence,
                id: sequence
            })
        );
        published.unwrap();
        extended.unwrap();
        head = repo.latest().await.unwrap().0;
        assert_eq!(head.sequence, sequence);
        assert_eq!(head.limits.timestamp, 3000 + sequence);
        samples.push(t.elapsed().as_micros());
    }
    samples.sort();
    println!(
        "S3 groups=4 batch=64 record_bytes=256 rounds=20 batches/s={:.1} logical_records/s={:.0} p50_us={} p99_us={}",
        20. / start.elapsed().as_secs_f64(),
        1280. / start.elapsed().as_secs_f64(),
        samples[9],
        samples[19]
    );
    let mut bad = build(&new, 23, head.tip.clone(), 64).await;
    bad.pieces.remove(&2);
    assert!(new.publish(bad, limits).await.is_err());
    let m = repo.latest().await.unwrap().1;
    repo.store
        .put(&repo.path(&m.pieces[&2].content), "corrupt".into())
        .await
        .unwrap();
    assert!(repo.get(&m.pieces[&2].content).await.is_err());
}
#[tokio::test]
#[ignore = "requires an isolated S3-compatible test bucket"]
async fn s3_reject_foreign_prefix_and_unsupported_preconditions() {
    let spec = spec();
    let repo = repository(spec.clone());
    repo.store.put("foreign", "foreign".into()).await.unwrap();
    let owner = Owner::new(&spec, Uuid::new_v4());
    assert!(repo.claim(&owner).await.is_err());
    let disabled = Repository::new(spec.clone(), repo.store.with_conditional_put_disabled());
    assert!(disabled.preflight().await.is_err());
}

#[tokio::test]
#[ignore = "requires an isolated S3-compatible test bucket"]
async fn s3_seal_includes_latest_reservation_and_fences_every_old_publisher() {
    let spec = spec();
    let repo = repository(spec.clone());
    let owner = Owner::new(&spec, Uuid::new_v4());
    let p = Publisher::acquire(repo.clone(), owner.clone(), grant(&spec, 1))
        .await
        .unwrap();
    let old = p
        .publish(
            build(&p, 1, None, 4).await,
            Limits {
                timestamp: 1000,
                id: 100,
            },
        )
        .await
        .unwrap();
    let job = Uuid::new_v4();
    let successor = Successor {
        target: Owner {
            identity: spec.identity.successor().unwrap(),
            lineage: job,
            bootstrap: [19; 32],
            mode: spec.dr.mode,
        },
        job,
        source: old.head.tip.clone().unwrap(),
        isolation: [1; 32],
    };
    let head = p
        .reserve(Limits {
            timestamp: 2000,
            id: 300,
        })
        .await
        .unwrap();
    assert!(repo.seal(&old.head, successor.clone()).await.is_err());
    let sealed = repo.seal(&head, successor.clone()).await.unwrap();
    assert_eq!(sealed.limits, head.limits);
    assert_eq!(repo.seal(&sealed, successor.clone()).await.unwrap(), sealed);
    let mut other = successor.clone();
    other.target.bootstrap = [12; 32];
    assert!(repo.seal(&sealed, other).await.is_err());
    assert!(
        p.reserve(Limits {
            timestamp: 3000,
            id: 400
        })
        .await
        .is_err()
    );
    assert!(
        p.publish(build(&p, 2, old.head.tip, 4).await, head.limits)
            .await
            .is_err()
    );
    assert!(
        Publisher::acquire(repo.clone(), owner, grant(&spec, 2))
            .await
            .is_err()
    );
    assert_eq!(
        Repository::discover(&spec.dr.root, repo.storage())
            .await
            .unwrap()
            .latest()
            .await
            .unwrap()
            .0,
        sealed
    );
    repo.storage()
        .put("CLUSTER.json", "{}".into())
        .await
        .unwrap();
    assert!(
        Repository::discover(&spec.dr.root, repo.storage())
            .await
            .is_err()
    );
}
