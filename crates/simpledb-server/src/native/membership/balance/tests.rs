use super::*;
use load::{GroupLoad, NodeLoad};
use simpledb_consensus::StateMachine;

async fn layout() -> (ClusterSpec, Directory, Report) {
    let mut spec = ClusterSpec::parse(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/native/cluster.example.json"
    )))
    .unwrap();
    let mut n = spec.nodes[0].clone();
    n.id = 4;
    n.host = "four".into();
    n.zone = Some("zone-4".into());
    n.store_id = Uuid::new_v4();
    n.sql = "http://127.0.0.1:19004".into();
    n.internal = "http://127.0.0.1:19104".into();
    spec.nodes.push(n);
    spec.validate().unwrap();
    let m = MetaMachine::new(Arc::new(spec.clone()));
    let at = Position {
        group: spec.groups().next().unwrap().uuid,
        term: 2,
        index: 5,
    };
    let op = MetaCommand::Bootstrap {
        id: spec.bootstrap_id,
        digest: spec.digest(),
        lineage: Uuid::new_v4(),
    };
    m.apply(at, &bincode::serialize(&op).unwrap())
        .await
        .unwrap();
    let MetaReply::Directory(d) = m.query(&MetaQuery::Directory).unwrap() else {
        panic!()
    };
    let mut r = Report::default();
    for id in 1..=4 {
        r.nodes.insert(
            id,
            NodeLoad {
                available: 64 << 30,
                disk: 128 << 30,
                used_permille: 500,
                eligible: true,
                millicores: 4000,
                replicas: if id == 4 { 0 } else { 3 },
                ..Default::default()
            },
        );
    }
    for id in 1..=4 {
        r.groups.insert(
            id,
            GroupLoad {
                node: 1,
                leader: 1,
                term: 2,
                zones: 3,
                caught_up: vec![2, 3],
                copy_bytes: 64 << 20,
                ..Default::default()
            },
        );
    }
    (spec, *d, r)
}
#[tokio::test]
async fn estimate_accounts_for_other_nodes_and_every_possible_destination() {
    let (s, d, mut r) = layout().await;
    for id in [2, 3] {
        let g = r.groups.get_mut(&id).unwrap();
        g.leader_load = 600;
        g.requests_per_sec = 560;
    }
    r.nodes.get_mut(&1).unwrap().leader_load = 1200;
    r.nodes.get_mut(&2).unwrap().leader_load = 710;
    r.nodes.get_mut(&4).unwrap().leader_load = 1050;
    let pick = |r: &Report| choose::choices(&s, &d, r, 1000).0;
    // Even an ideal destination cannot improve the third node's pressure.
    assert!(pick(&r).is_empty());
    r.nodes.get_mut(&4).unwrap().leader_load = 850;
    let p = pick(&r);
    assert_eq!(
        (p[0].reason, p[0].target, p[0].before, p[0].after),
        (Reason::LeaderLoad, 3, 1200, 850)
    );
    r.nodes.get_mut(&3).unwrap().cpu_permille = Some(960);
    assert!(pick(&r).is_empty());
    r.nodes.get_mut(&3).unwrap().cpu_permille = Some(10);
    for id in [2, 3] {
        r.groups.get_mut(&id).unwrap().caught_up.pop();
    }
    assert!(pick(&r).is_empty());
    // One hot LS cannot be split by repeated handoffs.
    r.groups.get_mut(&2).unwrap().caught_up.push(3);
    r.groups.get_mut(&2).unwrap().leader_load = 1200;
    assert!(pick(&r).is_empty());
}
#[tokio::test]
async fn reservations_zone_failures_and_copy_cost_change_the_choice() {
    let (s, mut d, mut r) = layout().await;
    r.replica_gap = 3;
    for i in [1, 2, 3] {
        r.nodes.get_mut(&i).unwrap().replicas = 2;
    }
    r.groups.get_mut(&2).unwrap().copy_bytes = 8 << 30;
    r.groups.get_mut(&3).unwrap().copy_bytes = 4 << 20;
    let pick = |d: &Directory, r: &Report| choose::choices(&s, d, r, 100).0;
    let p = pick(&d, &r);
    assert_eq!(
        (p[0].reason, p[0].group, p[0].target),
        (Reason::ReplicaCount, 3, 4)
    );
    assert!(p.iter().all(|p| p.group != 2 && p.group != META));
    r.nodes.get_mut(&4).unwrap().available = s.dr.reserve_disk_bytes + (4 << 20) - 1;
    assert!(pick(&d, &r).is_empty());
    r.nodes.get_mut(&4).unwrap().available = 64 << 30;
    d.nodes.get_mut(&4).unwrap().zone = Some("zone-2".into());
    assert!(pick(&d, &r).iter().all(|m| m.source == 2));
    d.nodes.get_mut(&4).unwrap().zone = Some("zone-4".into());
    r.nodes.get_mut(&1).unwrap().used_permille = 930;
    assert_eq!(pick(&d, &r)[0].reason, Reason::Capacity);
    d.fleet.control.paused.insert(Automation::Replica);
    assert!(pick(&d, &r).is_empty());
}
#[tokio::test]
async fn spikes_or_changes_of_target_do_not_accumulate_a_stability_interval() {
    let (mut s, d, mut r) = layout().await;
    s.scheduling.stable_ms = 2000;
    r.leader_gap = 3;
    r.nodes.get_mut(&1).unwrap().leaders = 3;
    let mut plans = choose::choices(&s, &d, &r, 100).0;
    assert!(plans.len() >= 2);
    let t = Instant::now();
    let mut mon = Monitor::default();
    let mut next = |i, p: &mut [Balance]| mon.remember(t + Duration::from_secs(i), p, &s);
    assert!(next(0, &mut plans).is_none());
    assert!(next(1, &mut []).is_none());
    assert!(next(2, &mut plans).is_none());
    plans[0].term += 1;
    assert!(next(3, &mut plans).is_none());
    assert_eq!(next(4, &mut plans), Some(1));
    assert_eq!(plans[0].observations, 2);
}

#[tokio::test]
async fn balance_handles_five_voter_zone_expansion_and_single_voter_groups() {
    use simpledb_common::native::Node;
    // 5-voter cluster with 6 nodes across 4 zones: initial voters [1..=5] cover 3 zones
    // (z1, z1, z2, z2, z3), and node 6 is in z4. Balance must propose a Reason::Zone move
    // improving 3 -> 4 zones without underflow when `zones > 3` and `caught_up.len() == 4`.
    let mut spec = ClusterSpec::parse(include_bytes!(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../deploy/native/cluster.example.json"
    )))
    .unwrap();
    spec.voters = 5;
    let zones_6 = ["z1", "z1", "z2", "z2", "z3", "z4"];
    spec.nodes = (1..=6u64)
        .map(|id| Node {
            id,
            store_id: Uuid::new_v4(),
            host: format!("host-{id}"),
            zone: Some(zones_6[id as usize - 1].into()),
            sql: format!("http://127.0.0.1:{}", 19000 + id),
            internal: format!("http://127.0.0.1:{}", 19100 + id),
            peer_cert_sha256: None,
            meta: true,
            data: true,
        })
        .collect();
    spec.meta = vec![1, 2, 3, 4, 5];
    spec.streams = BTreeMap::from([("ls-0".into(), vec![1, 2, 3, 4, 5])]);
    spec.default_cell = "ls-0".into();
    spec.validate().unwrap();
    let m = MetaMachine::new(Arc::new(spec.clone()));
    let at = Position {
        group: spec.groups().next().unwrap().uuid,
        term: 2,
        index: 5,
    };
    let op = MetaCommand::Bootstrap {
        id: spec.bootstrap_id,
        digest: spec.digest(),
        lineage: Uuid::new_v4(),
    };
    m.apply(at, &bincode::serialize(&op).unwrap())
        .await
        .unwrap();
    let MetaReply::Directory(d) = m.query(&MetaQuery::Directory).unwrap() else {
        panic!()
    };
    let mut r = Report::default();
    for id in 1..=6 {
        r.nodes.insert(
            id,
            NodeLoad {
                available: 64 << 30,
                disk: 128 << 30,
                used_permille: 400,
                eligible: true,
                millicores: 4000,
                replicas: if id == 6 { 0 } else { 1 },
                ..Default::default()
            },
        );
    }
    for id in [1u64, 2] {
        r.groups.insert(
            id,
            GroupLoad {
                node: 1,
                leader: 1,
                term: 2,
                zones: 3,
                caught_up: vec![2, 3, 4, 5],
                copy_bytes: 64 << 20,
                ..Default::default()
            },
        );
    }
    let plans = choose::choices(&spec, &d, &r, 1000).0;
    assert!(
        plans
            .iter()
            .any(|p| p.reason == Reason::Zone && p.target == 6 && p.before == 2 && p.after == 1),
        "expected 5-voter zone upgrade plan (3 -> 4 zones => before=5-3=2, after=5-4=1), got {plans:?}"
    );
    // Missing one caught-up follower (3 instead of 4) blocks balance cleanly.
    r.groups.get_mut(&1).unwrap().caught_up.pop();
    r.groups.get_mut(&2).unwrap().caught_up.pop();
    assert!(choose::choices(&spec, &d, &r, 1000).0.is_empty());

    // 1-voter cluster with 2 nodes: `caught_up` is empty (0 followers), replica count balance still runs!
    spec.voters = 1;
    spec.nodes.truncate(2);
    spec.meta = vec![1];
    spec.streams = BTreeMap::from([("ls-0".into(), vec![1]), ("ls-1".into(), vec![1])]);
    spec.validate().unwrap();
    let m1 = MetaMachine::new(Arc::new(spec.clone()));
    let at1 = Position {
        group: spec.groups().next().unwrap().uuid,
        term: 2,
        index: 5,
    };
    let op1 = MetaCommand::Bootstrap {
        id: spec.bootstrap_id,
        digest: spec.digest(),
        lineage: Uuid::new_v4(),
    };
    m1.apply(at1, &bincode::serialize(&op1).unwrap())
        .await
        .unwrap();
    let MetaReply::Directory(d1) = m1.query(&MetaQuery::Directory).unwrap() else {
        panic!()
    };
    let mut r1 = Report {
        replica_gap: 2,
        ..Default::default()
    };
    for id in 1..=2 {
        r1.nodes.insert(
            id,
            NodeLoad {
                available: 64 << 30,
                disk: 128 << 30,
                used_permille: 400,
                eligible: true,
                millicores: 4000,
                replicas: if id == 1 { 2 } else { 0 },
                leaders: if id == 1 { 2 } else { 0 },
                ..Default::default()
            },
        );
    }
    for id in [1u64, 2, 3] {
        r1.groups.insert(
            id,
            GroupLoad {
                node: 1,
                leader: 1,
                term: 2,
                zones: 1,
                caught_up: vec![],
                copy_bytes: 16 << 20,
                ..Default::default()
            },
        );
    }
    let plans1 = choose::choices(&spec, &d1, &r1, 1000).0;
    assert!(
        plans1
            .iter()
            .any(|p| p.reason == Reason::ReplicaCount && p.source == 1 && p.target == 2),
        "expected 1-voter replica count rebalance from node 1 to node 2, got {plans1:?}"
    );
}
