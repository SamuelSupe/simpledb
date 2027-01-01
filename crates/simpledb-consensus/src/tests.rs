use super::*;
use crate::transport::Network;
use axum::{
    Json,
    routing::{get, post},
};
use parking_lot::RwLock;
use simpledb_common::native::ClusterSpec;
use std::{
    path::Path,
    process::{Child, Command},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    sync::{Notify, mpsc},
    time::{sleep, timeout},
};

#[derive(Default)]
struct Prefix {
    values: RwLock<Vec<u8>>,
    reject: AtomicBool,
    reject_at: Option<u64>,
    apply_gate: Option<(Notify, Notify)>,
}
#[async_trait::async_trait]
impl StateMachine for Prefix {
    async fn apply(&self, at: Position, cmd: &[u8]) -> DbResult<Vec<u8>> {
        if let Some((entered, release)) = &self.apply_gate {
            entered.notify_one();
            release.notified().await;
        }
        if self.reject.load(Ordering::Relaxed) || self.reject_at == Some(at.index) {
            return Err(fault("apply failed"));
        }
        self.values.write().extend(cmd);
        Ok(cmd.to_vec())
    }
    async fn checkpoint(&self, _: Position) -> DbResult<Option<Vec<u8>>> {
        Ok(Some(self.values.read().clone()))
    }
    async fn restore(&self, _: Position, buf: &[u8]) -> DbResult<()> {
        *self.values.write() = buf.to_vec();
        Ok(())
    }
}

fn settings() -> Settings {
    Settings {
        tick: Duration::from_millis(30),
        election_ticks: 15,
        deadline: Duration::from_secs(2),
        ..Default::default()
    }
}
pub(crate) fn manifest() -> ClusterSpec {
    ClusterSpec::parse(include_bytes!(
        "../../../deploy/native/cluster.example.json"
    ))
    .unwrap()
}
fn replica(peer: u64) -> Replica {
    let spec = manifest();
    Replica {
        identity: spec.identity,
        group: spec.groups().next().unwrap(),
        peer,
        learner: peer > 3,
    }
}
async fn until(mut ok: impl FnMut() -> bool) {
    timeout(Duration::from_secs(10), async {
        while !ok() {
            sleep(Duration::from_millis(15)).await
        }
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn partition_reorder_membership_and_io_errors() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(256);
    let connected = Arc::new(RwLock::new(BTreeMap::<u64, Peer>::new()));
    let network = connected.clone();
    let pump = tokio::spawn(async move {
        while let Some(m) = rx.recv().await {
            let n = network.read();
            if !n.contains_key(&m.message.from) {
                continue;
            }
            if let Some(p) = n.get(&m.message.to) {
                let _ = p.receive(m.message.clone());
                if m.message.get_msg_type() == raft::eraftpb::MessageType::MsgAppend {
                    let _ = p.receive(m.message);
                }
            }
        }
    });
    let mut nodes = BTreeMap::new();
    for id in 1..=4 {
        let j = Journal::open(&dir.path().join(id.to_string())).unwrap();
        let state = Arc::new(Prefix::default());
        let p = Peer::start(
            j.clone(),
            replica(id),
            true,
            state.clone(),
            tx.clone(),
            settings(),
        )
        .await
        .unwrap();
        assert!(
            Peer::start(
                j.clone(),
                replica(id),
                true,
                state.clone(),
                tx.clone(),
                settings()
            )
            .await
            .is_err()
        );
        connected.write().insert(id, p.clone());
        nodes.insert(id, (p, j, state));
    }
    let first = &nodes[&1].0;
    first.campaign().await.unwrap();
    until(|| first.status().is_leader() && first.status().applied > 0).await;
    let ack = first.propose(vec![1]).await.unwrap();
    assert_eq!(ack.result, [1]);
    assert!(first.read_index().await.unwrap().index >= ack.position.index);
    until(|| nodes[&3].2.values.read().as_slice() == [1]).await;
    assert!(first.change(ConfChangeV2::default()).await.is_err());
    let mut add = ConfChangeV2::default();
    let mut learner = ConfChangeSingle {
        node_id: 4,
        ..Default::default()
    };
    learner.set_change_type(ConfChangeType::AddLearnerNode);
    add.mut_changes().push(learner);
    first.change(add).await.unwrap();
    until(|| nodes[&4].2.values.read().as_slice() == [1]).await;
    let mut joint = ConfChangeV2::default();
    joint.set_transition(ConfChangeTransition::Explicit);
    for (id, op) in [
        (4, ConfChangeType::AddNode),
        (3, ConfChangeType::RemoveNode),
    ] {
        let mut c = ConfChangeSingle {
            node_id: id,
            ..Default::default()
        };
        c.set_change_type(op);
        joint.mut_changes().push(c);
    }
    first.change(joint).await.unwrap();
    until(|| !first.status().outgoing.is_empty()).await;
    first.change(ConfChangeV2::default()).await.unwrap();
    until(|| {
        [1, 2, 4].iter().all(|k| {
            let s = nodes[k].0.status();
            s.voters.contains(&4) && !s.voters.contains(&3) && s.outgoing.is_empty()
        })
    })
    .await;
    connected.write().remove(&1);
    let (barrier, append) = tokio::join!(first.read_index(), first.propose(vec![99]));
    assert!(barrier.is_err() && append.is_err());
    assert_eq!(&*nodes[&1].2.values.read(), &[1]);
    until(|| [2, 4].iter().any(|id| nodes[id].0.status().is_leader())).await;
    let (leader, other) = if nodes[&2].0.status().is_leader() {
        (2, 4)
    } else {
        (4, 2)
    };
    let current = &nodes[&leader].0;
    until(|| current.status().applied > first.status().applied).await;
    current.propose(vec![2]).await.unwrap();
    connected.write().insert(1, first.clone());
    until(|| nodes[&1].2.values.read().as_slice() == [1, 2]).await;
    let old_applied = nodes[&other].0.status().applied;
    nodes[&other].2.reject.store(true, Ordering::Relaxed);
    current.propose(vec![3]).await.unwrap();
    until(|| nodes[&other].0.status().fault.is_some()).await;
    assert!(nodes[&other].0.status().applied >= old_applied);
    assert_eq!(&*nodes[&other].2.values.read(), &[1, 2]);
    let before = current.read_index().await.unwrap().index;
    nodes[&leader].1.fail_writes();
    assert!(current.propose(vec![4]).await.is_err());
    until(|| current.status().fault.is_some()).await;
    assert_eq!(current.status().applied, before);
    assert_eq!(&*nodes[&leader].2.values.read(), &[1, 2, 3]);
    for (peer, _, _) in nodes.values() {
        peer.shutdown().await;
    }
    let bad = Replica {
        peer: 2,
        ..replica(1)
    };
    assert!(
        Peer::start(
            nodes[&1].1.clone(),
            bad,
            false,
            Arc::new(Prefix::default()),
            tx,
            settings()
        )
        .await
        .is_err()
    );
    pump.abort();
}

#[tokio::test]
async fn persisted_then_commit_only_ready_replays_once() {
    use raft::eraftpb::{Entry, MessageType};
    let dir = tempfile::tempdir().unwrap();
    let j = Journal::open(dir.path()).unwrap();
    let (out, _rx) = mpsc::channel(32);
    let machine = Arc::new(Prefix::default());
    let p = Peer::start(
        j.clone(),
        replica(2),
        true,
        machine.clone(),
        out.clone(),
        settings(),
    )
    .await
    .unwrap();
    let mut m = Message {
        from: 1,
        to: 2,
        term: 1,
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgAppend);
    let e = Entry {
        term: 1,
        index: 1,
        data: vec![42].into(),
        ..Entry::default()
    };
    m.mut_entries().push(e);
    p.receive(m.clone()).unwrap();
    until(|| p.status().stable == 1).await;
    assert_eq!(p.status().applied, 0);
    assert!(machine.values.read().is_empty());
    let mut commit = m.clone();
    commit.clear_entries();
    commit.set_msg_type(MessageType::MsgHeartbeat);
    commit.commit = 1;
    p.receive(commit.clone()).unwrap();
    p.receive(m).unwrap();
    p.receive(commit).unwrap();
    until(|| p.status().applied == 1).await;
    p.shutdown().await;
    assert_eq!(&*machine.values.read(), &[42]);
    let restart = Arc::new(Prefix::default());
    let p = Peer::start(j, replica(2), false, restart.clone(), out, settings())
        .await
        .unwrap();
    assert_eq!(&*restart.values.read(), &[42]);
    assert_eq!(p.status().applied, 1);
    p.shutdown().await;
}

#[tokio::test]
async fn committed_prefix_survives_ready_boundaries_and_interrupted_apply() {
    use protobuf::Message as _;
    use raft::eraftpb::{Entry, EntryType, MessageType};

    let mut change = ConfChangeV2::default();
    let mut add = ConfChangeSingle {
        node_id: 4,
        ..Default::default()
    };
    add.set_change_type(ConfChangeType::AddLearnerNode);
    change.mut_changes().push(add);
    let membership = change.write_to_bytes().unwrap();
    let mut entries = [vec![42], membership.clone(), vec![43]].map(|data| Entry {
        term: 1,
        data: data.into(),
        ..Default::default()
    });
    for (i, entry) in entries.iter_mut().enumerate() {
        entry.index = i as u64 + 1;
    }
    entries[1].set_entry_type(EntryType::EntryConfChangeV2);

    // At commit time raft-rs returns the already persisted prefix in Ready,
    // and any newly persisted suffix in LightReady after advance_append.
    for stable in 0..=entries.len() {
        for interrupt in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let (out, _rx) = mpsc::channel(32);
            let machine = Arc::new(Prefix {
                reject_at: interrupt.then_some(3),
                ..Default::default()
            });
            let p = Peer::start(
                Journal::open(dir.path()).unwrap(),
                replica(2),
                true,
                machine.clone(),
                out.clone(),
                settings(),
            )
            .await
            .unwrap();
            let mut m = Message {
                from: 1,
                to: 2,
                term: 1,
                ..Default::default()
            };
            m.set_msg_type(MessageType::MsgAppend);
            if stable > 0 {
                m.mut_entries().extend(entries[..stable].iter().cloned());
                p.receive(m.clone()).unwrap();
                until(|| p.status().stable == stable as u64).await;
                assert!(machine.values.read().is_empty());
                assert!(p.status().learners.is_empty());
                assert_eq!(p.status().applied, 0);
                assert!(p.log_range(1, 1).await.is_err());
                m.clear_entries();
            }
            m.commit = 3;
            if stable == entries.len() {
                m.set_msg_type(MessageType::MsgHeartbeat);
            } else {
                m.index = stable as u64;
                m.log_term = u64::from(stable > 0);
                m.mut_entries().extend(entries[stable..].iter().cloned());
            }
            p.receive(m).unwrap();
            if interrupt {
                until(|| p.status().fault.is_some()).await;
                assert_eq!(&*machine.values.read(), &[42]);
                assert!(p.status().applied < 3);
                assert!(p.log_range(1, 3).await.is_err());
                assert!(p.checkpoint().await.is_err());
                assert!(p.read_index().await.is_err());
            } else {
                until(|| p.status().applied == 3).await;
                assert_eq!(&*machine.values.read(), &[42, 43]);
                assert_eq!(p.status().learners, [4]);
                assert_eq!(p.status().config_index, 2);
            }
            p.shutdown().await;
            let restored = Arc::new(Prefix::default());
            let p = Peer::start(
                Journal::reopen_for_test(dir.path()).await.unwrap(),
                replica(2),
                false,
                restored.clone(),
                out,
                settings(),
            )
            .await
            .unwrap();
            let s = p.status();
            assert_eq!((s.stable, s.committed, s.applied), (3, 3, 3));
            assert_eq!(s.config_index, 2);
            assert_eq!(s.learners, [4]);
            assert_eq!(&*restored.values.read(), &[42, 43]);
            let records = p.log_range(1, 3).await.unwrap();
            assert_eq!(records[0].kind, RecordKind::Command(vec![42]));
            assert_eq!(records[1].kind, RecordKind::Membership(membership.clone()));
            assert_eq!(records[2].kind, RecordKind::Command(vec![43]));
            assert_eq!(p.checkpoint().await.unwrap().index, 3);
            p.shutdown().await;
        }
    }
}

#[tokio::test]
async fn damaged_tail_rejected() {
    use std::io::Write;
    let dir = tempfile::tempdir().unwrap();
    {
        let j = Journal::open(dir.path()).unwrap();
        let _disk = j.attach(&replica(1), true).unwrap();
    }
    let file = std::fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .find(|e| e.file_name().to_string_lossy().ends_with(".raftlog"))
        .unwrap();
    // Under TolerateTailCorruption (required for fallocate + log recycle), a torn/zeroed
    // tail in the active last segment recovers cleanly.
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(file.path())
            .unwrap();
        f.write_all(&[0u8; 64]).unwrap();
        f.sync_all().unwrap();
    }
    {
        let j = Journal::reopen_for_test(dir.path()).await.unwrap();
        let _disk = j.attach(&replica(1), false).unwrap();
    }
    // Corrupting a non-last (closed) segment MUST still be rejected as fatal corruption.
    let seg2 = dir.path().join("0000000000000002.raftlog");
    std::fs::copy(file.path(), &seg2).unwrap();
    {
        let mut f = std::fs::OpenOptions::new()
            .append(true)
            .open(file.path())
            .unwrap();
        f.write_all(&[0xff; 64]).unwrap();
        f.sync_all().unwrap();
    }
    assert!(Journal::reopen_for_test(dir.path()).await.is_err());
}

// Each child opens a different on-disk log. The parent uses SIGKILL without a graceful close.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serve() {
    let Ok(dir) = std::env::var("SIMPLEDB_TEST_RAFT_DIR") else {
        return;
    };
    let root = Path::new(&dir);
    let spec: ClusterSpec =
        serde_json::from_slice(&std::fs::read(root.join("cluster")).unwrap()).unwrap();
    let id = std::env::var("SIMPLEDB_TEST_RAFT_ID")
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let net = Network::new(&spec, id, &[4; 32]).unwrap();
    let state = Arc::new(Prefix::default());
    let j = Pool::open(&root.join(id.to_string()), &net, true, 1).unwrap();
    let rep = replica(id);
    let peer = j
        .start(rep.clone(), true, state.clone(), settings())
        .await
        .unwrap();
    net.attach(&rep.group, peer.clone()).unwrap();
    let status = peer.clone();
    let write = peer.clone();
    let app = net
        .router()
        .route(
            "/status",
            get(move || async move { Json((status.status(), state.values.read().clone())) }),
        )
        .route(
            "/append",
            post(move |payload: bytes::Bytes| async move {
                let ok = write.propose(payload.to_vec()).await.is_ok()
                    && write.read_index().await.is_ok();
                Json(ok)
            }),
        )
        .route(
            "/image",
            post(move || async move { Json(peer.checkpoint().await.is_ok()) }),
        );
    let addr = spec
        .node(id)
        .unwrap()
        .internal
        .trim_start_matches("http://");
    axum::serve(tokio::net::TcpListener::bind(addr).await.unwrap(), app)
        .await
        .unwrap();
}

struct Process(Child);
impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}
fn start(root: &Path, id: u64) -> Process {
    Process(
        Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "tests::serve", "--nocapture"])
            .env("SIMPLEDB_TEST_RAFT_DIR", root)
            .env("SIMPLEDB_TEST_RAFT_ID", id.to_string())
            .spawn()
            .unwrap(),
    )
}
async fn inspect(
    spec: &ClusterSpec,
    nodes: &[u64],
    ok: impl Fn(&[(Status, Vec<u8>)]) -> bool,
) -> Vec<(Status, Vec<u8>)> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(1))
        .build()
        .unwrap();
    let mut results = vec![];
    for _ in 0..220 {
        results.clear();
        for &id in nodes {
            if let Ok(res) = client
                .get(format!("{}/status", spec.node(id).unwrap().internal))
                .send()
                .await
            {
                results.push(res.json().await.unwrap());
            }
        }
        if results.len() == nodes.len() && ok(&results) {
            return results;
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("did not converge: {results:?}");
}
async fn send(spec: &ClusterSpec, id: u64, op: &str, bytes: &'static [u8]) {
    let url = format!("{}/{op}", spec.node(id).unwrap().internal);
    assert!(
        reqwest::Client::new()
            .post(url)
            .body(bytes)
            .send()
            .await
            .unwrap()
            .json::<bool>()
            .await
            .unwrap()
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn durable_three_process_cluster() {
    let root = tempfile::tempdir().unwrap();
    let mut spec = manifest();
    let ports = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
        .collect::<Vec<_>>();
    for (n, socket) in spec.nodes.iter_mut().zip(&ports) {
        n.internal = format!("http://{}", socket.local_addr().unwrap());
    }
    std::fs::write(
        root.path().join("cluster"),
        serde_json::to_vec(&spec).unwrap(),
    )
    .unwrap();
    drop(ports);
    let mut ps = BTreeMap::new();
    for n in &spec.nodes {
        ps.insert(n.id, start(root.path(), n.id));
    }
    let all = [1, 2, 3];
    let elected = |v: &[(Status, Vec<u8>)]| {
        v.iter()
            .any(|(s, _)| s.is_leader() && s.term > 0 && s.applied >= 1 && s.committed == s.applied)
    };
    let states = inspect(&spec, &all, elected).await;
    let old = states.iter().find(|(s, _)| s.is_leader()).unwrap().0.peer;
    send(&spec, old, "append", b"a").await;
    inspect(&spec, &all, |v| v.iter().all(|(_, p)| p == b"a")).await;
    drop(ps.remove(&old));
    let live = ps.keys().copied().collect::<Vec<_>>();
    let states = inspect(&spec, &live, |v| {
        elected(v) && v.iter().all(|(s, _)| s.leader != old && s.applied >= 3)
    })
    .await;
    let next = states.iter().find(|(s, _)| s.is_leader()).unwrap().0.peer;
    send(&spec, next, "append", b"bc").await;
    inspect(&spec, &live, |v| v.iter().all(|(_, p)| p == b"abc")).await;
    for &id in &live {
        send(&spec, id, "image", b"").await;
    }
    send(&spec, next, "append", b"d").await;
    ps.insert(old, start(root.path(), old));
    inspect(&spec, &all, |v| {
        v.iter()
            .all(|(s, p)| p == b"abcd" && s.snapshot > 0 && s.applied <= s.stable)
    })
    .await;
    ps.clear();
    for &id in &all {
        ps.insert(id, start(root.path(), id));
    }
    inspect(&spec, &all, |v| {
        elected(v) && v.iter().all(|(s, p)| p == b"abcd" && s.applied <= s.stable)
    })
    .await;
}

#[tokio::test]
async fn leader_read_needs_fresh_quorum_but_only_mixed_probe_advances_followers() {
    use raft::eraftpb::MessageType;
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(256);
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        let mut spec = replica(id);
        spec.group = manifest().groups().nth(1).unwrap();
        let peer = Peer::start(
            Journal::open(&dir.path().join(id.to_string())).unwrap(),
            spec,
            true,
            Arc::new(Prefix::default()),
            tx.clone(),
            Settings {
                // No periodic heartbeat may race the two explicit probes.
                tick: Duration::from_secs(60),
                piggyback_commits: true,
                merge_ready: true,
                ..settings()
            },
        )
        .await
        .unwrap();
        nodes.insert(id, peer);
    }
    let (hold, mut replies) = mpsc::channel(8);
    let route = nodes.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            if m.get_msg_type() == MessageType::MsgHeartbeatResponse && !m.get_context().is_empty()
            {
                hold.send(m).await.unwrap();
            } else {
                route[&m.to].receive(m).unwrap();
            }
        }
    });
    let leader = &nodes[&1];
    leader.campaign().await.unwrap();
    until(|| {
        let status = leader.status();
        status.serving && (2..=3).all(|id| status.matched[&id] == status.applied)
    })
    .await;
    let at = leader.propose(vec![7]).await.unwrap().position;
    until(|| (2..=3).all(|id| leader.status().matched[&id] == at.index)).await;
    let local = leader.read_index_local();
    tokio::pin!(local);
    let (ack, late) = tokio::select! {
        r = &mut local => panic!("read completed without a quorum response: {r:?}"),
        pair = async { (replies.recv().await.unwrap(), replies.recv().await.unwrap()) } => pair,
    };
    assert_eq!(ack.get_context(), late.get_context());
    assert!(ack.commit < at.index && late.commit < at.index);
    leader.receive(ack).unwrap();
    assert_eq!(local.await.unwrap(), at);
    assert!((2..=3).all(|id| nodes[&id].status().applied < at.index));

    // The first reader is local, but the cohort also has a follower consumer.
    // Replaying the other response to the first probe cannot certify this one.
    let mixed = async { tokio::join!(biased; leader.read_index_local(), leader.read_index()) };
    tokio::pin!(mixed);
    let fresh = tokio::select! {
        r = &mut mixed => panic!("read completed without a quorum response: {r:?}"),
        m = replies.recv() => m.unwrap(),
    };
    assert_ne!(fresh.get_context(), late.get_context());
    assert_eq!(fresh.commit, at.index);
    leader.receive(late).unwrap();
    let _ = leader.configuration_at(at).await.unwrap();
    tokio::select! {
        biased;
        r = &mut mixed => panic!("late response certified a new read: {r:?}"),
        _ = std::future::ready(()) => {}
    }
    leader.receive(fresh).unwrap();
    let (a, b) = mixed.await;
    assert_eq!(a.unwrap(), at);
    assert_eq!(b.unwrap(), at);
    until(|| (2..=3).all(|id| nodes[&id].status().applied == at.index)).await;
    assert_eq!(leader.status().counters.read_rounds, 2);
    pump.abort();
    for peer in nodes.values() {
        peer.shutdown().await;
    }
}

#[tokio::test]
async fn batched_proposals_out_of_order_ack_and_late_reader() {
    use raft::eraftpb::MessageType;
    let dir = tempfile::tempdir().unwrap();
    let mut nodes = BTreeMap::new();
    let (tx, mut rx) = mpsc::channel::<Outbound>(2048);
    let mut states = Vec::new();
    let mut journals = Vec::new();
    for id in 1..=3 {
        let machine = Arc::new(Prefix::default());
        let j = Journal::open(&dir.path().join(id.to_string())).unwrap();
        journals.push(j.clone());
        let p = Peer::start(
            j,
            replica(id),
            true,
            machine.clone(),
            tx.clone(),
            Settings {
                piggyback_commits: true,
                merge_ready: true,
                queue: 32,
                ..settings()
            },
        )
        .await
        .unwrap();
        nodes.insert(id, p);
        states.push(machine);
    }
    let delay = Arc::new(AtomicBool::new(false));
    let paused = delay.clone();
    let held = Arc::new(parking_lot::Mutex::new(Vec::new()));
    let buffer = held.clone();
    let route = nodes.clone();
    let pump = tokio::spawn(async move {
        while let Some(m) = rx.recv().await {
            if paused.load(Ordering::SeqCst)
                && m.message.to == 1
                && m.message.get_msg_type() == MessageType::MsgAppendResponse
            {
                buffer.lock().push(m.message);
            } else {
                let _ = route[&m.message.to].receive(m.message);
            }
        }
    });
    let leader = &nodes[&1];
    leader.campaign().await.unwrap();
    until(|| leader.status().is_leader() && leader.status().applied > 0).await;
    let base = leader.read_index().await.unwrap().index;
    journals[0].pause_flush();
    let copy = leader.clone();
    let pending = tokio::spawn(async move { copy.propose(vec![0]).await });
    // Followers can persist before the leader finishes its local sync.
    // No acknowledgement or state-machine application can escape that hold.
    until(|| nodes[&2].status().stable > base && nodes[&3].status().stable > base).await;
    assert_eq!(leader.status().stable, base);
    assert!(states.iter().all(|s| s.values.read().is_empty()) && !pending.is_finished());
    journals[0].resume_flush();
    let base = pending.await.unwrap().unwrap().position.index;
    // A batch must consume one queue slot per item, reject an impossible
    // cohort before accepting any prefix and release every reservation.
    let refused = leader.propose_many(vec![vec![99]; 33]).await;
    assert!(
        refused
            .iter()
            .all(|r| matches!(r, Err(DbError::ServerBusy(_))))
    );
    assert_eq!(leader.read_index().await.unwrap().index, base);
    delay.store(true, Ordering::SeqCst);
    let copy = leader.clone();
    let flight = tokio::spawn(async move {
        copy.propose_many((1u8..=24).map(|i| vec![i]).collect())
            .await
    });
    until(|| held.lock().iter().any(|m| m.index == base + 24)).await;
    assert!(states[0].values.read().as_slice() == [0] && !flight.is_finished());
    delay.store(false, Ordering::SeqCst);
    let mut responses = std::mem::take(&mut *held.lock());
    responses.sort_by_key(|m| std::cmp::Reverse(m.index));
    for m in responses {
        leader.receive(m.clone()).unwrap();
        leader.receive(m).unwrap();
    }
    for (i, r) in flight.await.unwrap().into_iter().enumerate() {
        let ack = r.unwrap();
        assert_eq!(ack.position.index, base + i as u64 + 1);
        assert_eq!(ack.result, vec![(i + 1) as u8]);
    }
    let (a, b, c, d) = tokio::join!(
        leader.read_index(),
        leader.read_index(),
        leader.read_index(),
        leader.read_index()
    );
    for r in [a, b, c, d] {
        assert!(r.unwrap().index >= base + 24)
    }
    let old = WaveGuard::applied(&leader.status()).unwrap();
    let late = leader.propose(vec![25]).await.unwrap();
    let mut stale = leader.submit_wave(vec![vec![91]], Some(old)).unwrap();
    assert!(matches!(stale.admission().await, Admission::Stale));
    assert!(stale.finish().await.iter().all(Result::is_err));
    assert!(leader.read_index().await.unwrap().index >= late.position.index);
    let s = leader.status().counters;
    assert!(s.peak_pending >= 2 && s.peak_read_batch >= 2 && s.read_rounds < s.read_requests);
    let prefix = WaveGuard::applied(&leader.status()).unwrap();
    let mut first = leader.submit_wave(vec![vec![26]], Some(prefix)).unwrap();
    let Admission::Accepted(tail) = first.admission().await else {
        panic!("first wave not admitted")
    };
    let mut second = leader.submit_wave(vec![vec![27]], Some(tail)).unwrap();
    assert!(matches!(second.admission().await, Admission::Accepted(_)));
    assert_eq!(
        second.finish().await[0].as_ref().unwrap().position.index,
        late.position.index + 2
    );
    assert_eq!(
        first.finish().await[0].as_ref().unwrap().position.index,
        late.position.index + 1
    );
    let mut replay = leader.submit_wave(vec![vec![92]], Some(tail)).unwrap();
    assert!(matches!(replay.admission().await, Admission::Stale));
    let expected: Vec<u8> = (0..=27).collect();
    until(|| states.iter().all(|s| *s.values.read() == expected)).await;
    pump.abort();
    for p in nodes.values() {
        p.shutdown().await
    }
}

#[tokio::test]
async fn skip_commit_sync_eliminates_commit_only_flushes_and_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(256);
    let mut nodes = BTreeMap::new();
    let mut states = Vec::new();
    let mut journals = Vec::new();
    for id in 1..=3 {
        let mut spec = replica(id);
        spec.group = manifest().groups().nth(1).unwrap();
        let state = Arc::new(Prefix::default());
        let journal = Journal::open(&dir.path().join(id.to_string())).unwrap();
        let peer = Peer::start(
            journal.clone(),
            spec,
            true,
            state.clone(),
            tx.clone(),
            Settings {
                skip_commit_sync: true,
                piggyback_commits: true,
                merge_ready: true,
                ..settings()
            },
        )
        .await
        .unwrap();
        states.push(state);
        journals.push(journal);
        nodes.insert(id, peer);
    }
    let route = nodes.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            let _ = route[&m.to].receive(m);
        }
    });
    let leader = &nodes[&1];
    leader.campaign().await.unwrap();
    until(|| leader.status().is_leader() && leader.status().applied >= 1).await;
    for i in 1u8..=8 {
        let ack = leader.propose(vec![i]).await.unwrap();
        assert_eq!(ack.result, vec![i]);
    }
    assert_eq!(leader.status().counters.progress_readies, 0);
    let expected: Vec<u8> = (1..=8).collect();
    until(|| states.iter().all(|s| *s.values.read() == expected)).await;
    pump.abort();
    for p in nodes.values() {
        p.shutdown().await;
    }
    drop(nodes);
    drop(journals);
    // Reopen all 3 peers and verify full state survives shutdown and fast flock release.
    let (tx2, mut rx2) = mpsc::channel::<Outbound>(256);
    let mut reopened = BTreeMap::new();
    let mut states2 = Vec::new();
    for id in 1..=3 {
        let mut spec = replica(id);
        spec.group = manifest().groups().nth(1).unwrap();
        let state = Arc::new(Prefix::default());
        let journal = Journal::open(&dir.path().join(id.to_string())).unwrap();
        let peer = Peer::start(
            journal,
            spec,
            false,
            state.clone(),
            tx2.clone(),
            Settings {
                skip_commit_sync: true,
                piggyback_commits: true,
                merge_ready: true,
                ..settings()
            },
        )
        .await
        .unwrap();
        states2.push(state);
        reopened.insert(id, peer);
    }
    let route2 = reopened.clone();
    let pump2 = tokio::spawn(async move {
        while let Some(packet) = rx2.recv().await {
            let m = packet.message;
            let _ = route2[&m.to].receive(m);
        }
    });
    until(|| states2.iter().all(|s| *s.values.read() == expected)).await;
    pump2.abort();
    for p in reopened.values() {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn leader_lease_serves_zero_rtt_reads_and_invalidates_on_transfer_and_partition() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(256);
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        let mut spec = replica(id);
        spec.group = manifest().groups().nth(1).unwrap();
        let peer = Peer::start(
            Journal::open(&dir.path().join(id.to_string())).unwrap(),
            spec,
            true,
            Arc::new(Prefix::default()),
            tx.clone(),
            Settings {
                tick: Duration::from_millis(30),
                election_ticks: 10,
                lease_read: true,
                skip_commit_sync: true,
                ..settings()
            },
        )
        .await
        .unwrap();
        nodes.insert(id, peer);
    }
    let partition = Arc::new(AtomicBool::new(false));
    let route = nodes.clone();
    let part = partition.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            if part.load(Ordering::Relaxed) && (m.from == 1 || m.to == 1) {
                continue;
            }
            let _ = route[&m.to].receive(m);
        }
    });
    let leader = &nodes[&1];
    leader.campaign().await.unwrap();
    until(|| leader.status().is_leader() && leader.status().applied >= 1).await;
    let ack = leader.propose(vec![7]).await.unwrap();
    // Committing a proposal establishes a valid leader lease; subsequent reads need 0 extra read_rounds.
    until(|| leader.has_valid_lease()).await;
    let before = leader.status().counters;
    for _ in 0..32 {
        let pos = leader.read_index().await.unwrap();
        assert_eq!(pos.index, ack.position.index);
        let pos_local = leader.read_index_local().await.unwrap();
        assert_eq!(pos_local.index, ack.position.index);
    }
    let after = leader.status().counters;
    assert_eq!(after.read_rounds, before.read_rounds);
    assert_eq!(after.read_requests - before.read_requests, 64);

    // Partitioning the leader must expire its lease before followers elect a new leader.
    partition.store(true, Ordering::Relaxed);
    until(|| !leader.has_valid_lease()).await;
    assert!(leader.try_lease_read().is_none());
    // Election alone precedes applying the new term's entry. Proposals require both.
    until(|| nodes[&2].is_serving_leader() || nodes[&3].is_serving_leader()).await;
    let new_leader_id = if nodes[&2].is_serving_leader() { 2 } else { 3 };
    let new_leader = &nodes[&new_leader_id];
    new_leader.propose(vec![9]).await.unwrap();
    // Partitioned old leader still cannot serve a lease read.
    assert!(leader.try_lease_read().is_none());

    // Transferring leadership from the new leader immediately invalidates its lease.
    let target = if new_leader_id == 2 { 3 } else { 2 };
    until(|| new_leader.has_valid_lease()).await;
    new_leader.transfer(target).await.unwrap();
    assert!(!new_leader.has_valid_lease());
    until(|| nodes[&target].is_serving_leader()).await;

    pump.abort();
    for p in nodes.values() {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn sec_non_contiguous_msg_append_never_panics_or_corrupts_quorum() {
    use raft::eraftpb::{Entry, Message, MessageType};
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel(256);
    let mut nodes = BTreeMap::new();
    for id in 1..=3 {
        let mut spec = replica(id);
        spec.group = manifest().groups().nth(1).unwrap();
        let peer = Peer::start(
            Journal::open(&dir.path().join(id.to_string())).unwrap(),
            spec,
            true,
            Arc::new(Prefix::default()),
            tx.clone(),
            settings(),
        )
        .await
        .unwrap();
        nodes.insert(id, peer);
    }
    let route = nodes.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            assert!(
                crate::driver::valid_append_entries(&m),
                "leader emitted non-contiguous MsgAppend: {m:?}"
            );
            let _ = route[&m.to].receive(m);
        }
    });
    let leader = &nodes[&1];
    leader.campaign().await.unwrap();
    until(|| leader.status().is_leader() && leader.status().applied >= 1).await;
    let ack = leader.propose(vec![11]).await.unwrap();
    let idx = ack.position.index;
    let term = ack.position.term;
    until(|| nodes[&2].status().applied >= idx && nodes[&3].status().applied >= idx).await;

    // 1) Leader-side coalescing test: feed commit-advancing ACK + follower reject back-to-back
    // into leader inbox so an empty MsgAppend is queued right before a re-probing reject.
    // Our `!has_empty_append_in_msgs()` guard must flush `ready()` before stepping the reject,
    // ensuring `raft-0.7.0` `try_batching` never produces a non-contiguous MsgAppend!
    let mut ack_m = Message::default();
    ack_m.set_msg_type(MessageType::MsgAppendResponse);
    ack_m.from = 3;
    ack_m.to = 1;
    ack_m.term = term;
    ack_m.index = idx;
    let mut rej_m = Message::default();
    rej_m.set_msg_type(MessageType::MsgAppendResponse);
    rej_m.from = 2;
    rej_m.to = 1;
    rej_m.term = term;
    rej_m.index = idx + 1;
    rej_m.reject = true;
    rej_m.reject_hint = idx - 1;
    rej_m.log_term = term;
    leader.receive(ack_m).unwrap();
    leader.receive(rej_m).unwrap();

    // 2) Follower-side defense-in-depth: reproduce the exact malformed MsgAppend that raft-0.7.0
    // `batch_append: true` produces when an empty MsgAppend at `idx` is merged with re-probed
    // entries `[idx-1, idx]`: without our guard, follower 2 panics in `raft_log.rs:292`.
    let mut bad = Message::default();
    bad.set_msg_type(MessageType::MsgAppend);
    bad.from = 1;
    bad.to = 2;
    bad.term = term;
    bad.index = idx;
    bad.log_term = term;
    bad.commit = idx + 2;
    let e1 = Entry { index: idx - 1, term, ..Default::default() };
    let e2 = Entry { index: idx, term, ..Default::default() };
    bad.set_entries(vec![e1, e2].into());
    assert!(!crate::driver::valid_append_entries(&bad));
    nodes[&2].receive(bad).unwrap();

    // Follower 2 must remain alive (no Raft panic) and cleanly replicate subsequent proposals.
    let ack2 = leader.propose(vec![22]).await.unwrap();
    until(|| nodes[&2].status().applied >= ack2.position.index).await;
    assert_eq!(nodes[&2].status().applied, ack2.position.index);

    pump.abort();
    for p in nodes.values() {
        p.shutdown().await;
    }
}

#[tokio::test]
async fn single_voter_raft_elections_lease_reads_recovery_and_conf_change() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(256);
    let group = Group {
        id: 2,
        uuid: uuid::Uuid::new_v4(),
        name: "ls-0".into(),
        voters: vec![1],
    };
    let identity = Identity {
        cluster_uuid: uuid::Uuid::new_v4(),
        generation: 1,
    };
    let spec_1 = Replica {
        identity,
        group: group.clone(),
        peer: 1,
        learner: false,
    };
    let sm_1 = Arc::new(Prefix::default());
    let peer_1 = Peer::start(
        Journal::open(&dir.path().join("1")).unwrap(),
        spec_1.clone(),
        true,
        sm_1.clone(),
        tx.clone(),
        Settings {
            tick: Duration::from_millis(30),
            election_ticks: 10,
            lease_read: true,
            skip_commit_sync: true,
            ..settings()
        },
    )
    .await
    .unwrap();
    let peers = Arc::new(RwLock::new(BTreeMap::from([(1u64, peer_1.clone())])));
    let route = peers.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            let dst = route.read().get(&m.to).cloned();
            if let Some(p) = dst {
                let _ = p.receive(m);
            }
        }
    });

    // Self-election, writes, reads, and leader lease all work cleanly with 1 voter.
    until(|| peer_1.is_serving_leader()).await;
    assert_eq!(peer_1.status().voters, vec![1]);
    let ack1 = peer_1.propose(b"hello-1-voter".to_vec()).await.unwrap();
    assert_eq!(ack1.result, b"hello-1-voter");
    let pos = peer_1.read_index().await.unwrap();
    assert!(pos.index >= ack1.position.index);
    until(|| peer_1.has_valid_lease()).await;
    assert!(peer_1.try_lease_read().is_some());
    peer_1.checkpoint().await.unwrap();

    // Cold restart recovery on the 1-voter journal preserves state and resumes serving.
    peer_1.shutdown().await;
    let sm_reopened = Arc::new(Prefix::default());
    let peer_1 = Peer::start(
        Journal::open(&dir.path().join("1")).unwrap(),
        spec_1,
        false,
        sm_reopened.clone(),
        tx.clone(),
        Settings {
            tick: Duration::from_millis(30),
            election_ticks: 10,
            lease_read: true,
            skip_commit_sync: true,
            ..settings()
        },
    )
    .await
    .unwrap();
    peers.write().insert(1, peer_1.clone());
    until(|| peer_1.is_serving_leader()).await;
    assert_eq!(*sm_reopened.values.read(), b"hello-1-voter");
    let ack2 = peer_1.propose(b"-after-restart".to_vec()).await.unwrap();
    assert_eq!(*sm_reopened.values.read(), b"hello-1-voter-after-restart");

    // Live 1-voter replacement via Journal::provision + AddLearner -> EnterJoint -> LeaveJoint.
    let spec_2 = Replica {
        identity,
        group,
        peer: 2,
        learner: true,
    };
    let hist_cfg = peer_1.configuration_at(ack1.position).await.unwrap();
    let journal_2 = Journal::open(&dir.path().join("2")).unwrap();
    journal_2
        .provision(
            None,
            &spec_2,
            ack1.position,
            &hist_cfg,
            b"hello-1-voter".to_vec(),
        )
        .unwrap();
    let sm_2 = Arc::new(Prefix::default());
    let peer_2 = Peer::start(
        journal_2,
        spec_2,
        false,
        sm_2.clone(),
        tx.clone(),
        settings(),
    )
    .await
    .unwrap();
    peers.write().insert(2, peer_2.clone());

    let mk_cc = |ops: &[(u64, ConfChangeType)], explicit: bool| {
        let mut cc = ConfChangeV2::default();
        if explicit {
            cc.set_transition(ConfChangeTransition::Explicit);
        }
        for &(node_id, ct) in ops {
            let mut single = ConfChangeSingle {
                node_id,
                ..Default::default()
            };
            single.set_change_type(ct);
            cc.mut_changes().push(single);
        }
        cc
    };
    peer_1
        .change(mk_cc(&[(2, ConfChangeType::AddLearnerNode)], false))
        .await
        .unwrap();
    until(|| peer_2.status().applied >= ack2.position.index).await;
    peer_1
        .change(mk_cc(
            &[
                (2, ConfChangeType::AddNode),
                (1, ConfChangeType::RemoveNode),
            ],
            true,
        ))
        .await
        .unwrap();
    peer_1.change(mk_cc(&[], false)).await.unwrap();
    until(|| {
        let s = peer_2.status();
        s.is_leader() && s.serving && s.voters == vec![2] && s.outgoing.is_empty()
    })
    .await;
    peer_2.propose(b"-on-node2".to_vec()).await.unwrap();
    assert_eq!(
        *sm_2.values.read(),
        b"hello-1-voter-after-restart-on-node2"
    );

    pump.abort();
    peer_1.shutdown().await;
    peer_2.shutdown().await;
}

#[tokio::test]
async fn five_voter_raft_survives_two_simultaneous_failures_and_blocks_on_three() {
    let dir = tempfile::tempdir().unwrap();
    let (tx, mut rx) = mpsc::channel::<Outbound>(512);
    let group = Group {
        id: 2,
        uuid: uuid::Uuid::new_v4(),
        name: "ls-0".into(),
        voters: vec![1, 2, 3, 4, 5],
    };
    let identity = Identity {
        cluster_uuid: uuid::Uuid::new_v4(),
        generation: 1,
    };
    let mut nodes = BTreeMap::new();
    let mut machines = BTreeMap::new();
    for id in 1..=5u64 {
        let sm = Arc::new(Prefix::default());
        let peer = Peer::start(
            Journal::open(&dir.path().join(id.to_string())).unwrap(),
            Replica {
                identity,
                group: group.clone(),
                peer: id,
                learner: false,
            },
            true,
            sm.clone(),
            tx.clone(),
            Settings {
                tick: Duration::from_millis(30),
                election_ticks: 10,
                lease_read: true,
                skip_commit_sync: true,
                ..settings()
            },
        )
        .await
        .unwrap();
        nodes.insert(id, peer);
        machines.insert(id, sm);
    }
    let blocked = Arc::new(RwLock::new(std::collections::BTreeSet::<u64>::new()));
    let route = nodes.clone();
    let blocked_pump = blocked.clone();
    let pump = tokio::spawn(async move {
        while let Some(packet) = rx.recv().await {
            let m = packet.message;
            {
                let b = blocked_pump.read();
                if b.contains(&m.from) || b.contains(&m.to) {
                    continue;
                }
            }
            let _ = route[&m.to].receive(m);
        }
    });

    nodes[&1].campaign().await.unwrap();
    until(|| nodes[&1].is_serving_leader()).await;
    let mut voters = nodes[&1].status().voters;
    voters.sort();
    assert_eq!(voters, vec![1, 2, 3, 4, 5]);
    let ack1 = nodes[&1].propose(b"five-way-".to_vec()).await.unwrap();
    until(|| (1..=5).all(|id| nodes[&id].status().applied >= ack1.position.index)).await;

    // Simultaneously kill/isolate 2 nodes (including the current leader 1 + follower 5).
    blocked.write().extend([1u64, 5u64]);
    until(|| [2u64, 3, 4].iter().any(|id| nodes[id].is_serving_leader())).await;
    let new_leader_id = [2u64, 3, 4]
        .into_iter()
        .find(|id| nodes[id].is_serving_leader())
        .unwrap();
    let new_leader = &nodes[&new_leader_id];

    // Remaining 3/5 quorum must still commit writes and serve linearizable reads!
    let ack2 = new_leader.propose(b"quorum-3-of-5".to_vec()).await.unwrap();
    let rd = new_leader.read_index().await.unwrap();
    assert!(rd.index >= ack2.position.index);
    until(|| [2u64, 3, 4].iter().all(|id| nodes[id].status().applied >= ack2.position.index)).await;
    assert_eq!(*machines[&new_leader_id].values.read(), b"five-way-quorum-3-of-5");

    // Isolating a 3rd node leaves only 2/5 voters -> lease must expire (no quorum).
    let third = [2u64, 3, 4]
        .into_iter()
        .find(|&id| id != new_leader_id)
        .unwrap();
    blocked.write().insert(third);
    until(|| !new_leader.has_valid_lease()).await;
    assert!(new_leader.try_lease_read().is_none());

    // Healing restores all 5 nodes to full convergence.
    blocked.write().clear();
    until(|| {
        (1..=5).all(|id| *machines[&id].values.read() == b"five-way-quorum-3-of-5")
    })
    .await;

    pump.abort();
    for p in nodes.values() {
        p.shutdown().await;
    }
}
