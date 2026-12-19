//! Drive three real voters one response at a time, keeping the other
//! follower's append acknowledgement out of the leader's read window.
use super::*;
use raft::eraftpb::MessageType::{self, MsgAppendResponse, MsgHeartbeatResponse};
use std::pin::{Pin, pin};

fn data_replica(id: u64) -> Replica {
    Replica {
        group: manifest().groups().nth(1).unwrap(),
        ..replica(id)
    }
}

// The first poll of a Peer request enqueues it. Polling in the test task
// also makes the order of adjacent requests deterministic.
async fn pending<F: Future>(f: Pin<&mut F>)
where
    F::Output: std::fmt::Debug,
{
    tokio::select! {
        biased;
        result = f => panic!("unexpected completion: {result:?}"),
        _ = std::future::ready(()) => {}
    }
}

struct Voters {
    peers: BTreeMap<u64, Peer>,
    rx: mpsc::Receiver<Outbound>,
    journal: Journal,
    state: Arc<Prefix>,
    dir: tempfile::TempDir,
}

impl Voters {
    // Route the real messages, returning only the pair of replies under test.
    async fn replies(&mut self, kind: MessageType, after: u64) -> [Message; 2] {
        timeout(Duration::from_secs(4), async {
            let mut held = BTreeMap::new();
            while held.len() < 2 {
                let m = self.rx.recv().await.unwrap().message;
                if m.to == 1
                    && m.get_msg_type() == kind
                    && (kind != MsgAppendResponse || m.index > after)
                {
                    assert!(!m.reject);
                    assert!(held.insert(m.from, m).is_none());
                } else {
                    self.peers[&m.to].receive(m).unwrap();
                }
            }
            [held.remove(&2).unwrap(), held.remove(&3).unwrap()]
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "missing {kind:?} while leader is {:?}",
                self.peers[&1].status()
            )
        })
    }

    async fn probes(&mut self) -> [Message; 2] {
        let replies = self.replies(MsgHeartbeatResponse, 0).await;
        assert!(!replies[0].get_context().is_empty());
        assert_eq!(replies[0].get_context(), replies[1].get_context());
        replies
    }

    async fn prepared(hint: bool) -> (Self, PendingWave, [Message; 2]) {
        Self::with_settings(Settings {
            ready_read_overlap: true,
            overlap_commit_hint: hint,
            ..settings()
        })
        .await
    }

    async fn with_settings(options: Settings) -> (Self, PendingWave, [Message; 2]) {
        let dir = tempfile::tempdir().unwrap();
        let (tx, rx) = mpsc::channel(128);
        let journal = Journal::open(&dir.path().join("1")).unwrap();
        let state = Arc::new(Prefix {
            apply_gate: Some(Default::default()),
            ..Default::default()
        });
        let mut peers = BTreeMap::new();
        for id in 1..=3 {
            let (disk, machine) = if id == 1 {
                (journal.clone(), state.clone())
            } else {
                (
                    Journal::open(&dir.path().join(id.to_string())).unwrap(),
                    Arc::new(Prefix::default()),
                )
            };
            let peer = Peer::start(
                disk,
                data_replica(id),
                true,
                machine,
                tx.clone(),
                Settings {
                    // No timer can manufacture a replacement proof.
                    tick: Duration::from_secs(60),
                    deadline: Duration::from_secs(10),
                    merge_ready: true,
                    piggyback_commits: true,
                    ..options
                },
            )
            .await
            .unwrap();
            peers.insert(id, peer);
        }
        let leader = peers[&1].clone();
        let mut voters = Self {
            peers,
            rx,
            journal,
            state,
            dir,
        };
        leader.campaign().await.unwrap();
        let first = voters.replies(MsgAppendResponse, 0).await;
        let base = first[0].index;
        for m in first {
            leader.receive(m).unwrap();
        }
        until(|| {
            let s = leader.status();
            s.serving && s.applied == base && (2..=3).all(|id| s.matched[&id] == base)
        })
        .await;

        let write = leader.submit_wave(vec![vec![7]], None).unwrap();
        let acks = voters.replies(MsgAppendResponse, base).await;
        until(|| leader.status().stable == base + 1 && voters.journal.flush_idle()).await;
        assert_eq!(leader.status().committed, base);
        voters.journal.pause_flush();
        (voters, write, acks)
    }

    async fn close(self) -> tempfile::TempDir {
        for peer in self.peers.values() {
            peer.shutdown().await;
        }
        self.dir
    }
}

#[tokio::test]
async fn tracing_alone_does_not_send_a_point_probe_during_sync_or_apply() {
    let (mut c, write, [a, _]) = Voters::with_settings(Settings {
        trace_ready: true,
        ready_read_overlap: false,
        ..settings()
    })
    .await;
    let leader = c.peers[&1].clone();
    leader.receive(a).unwrap();
    let mut read = pin!(leader.read_index_point());
    pending(read.as_mut()).await;
    until(|| c.journal.pending_flushes() == 1).await;
    assert!(c.rx.is_empty());
    c.journal.resume_flush();
    let (entered, release) = c.state.apply_gate.as_ref().unwrap();
    timeout(Duration::from_secs(4), entered.notified())
        .await
        .unwrap();
    assert!(c.rx.is_empty());
    release.notify_one();
    let at = write.finish().await.pop().unwrap().unwrap().position;
    let [ack, _] = c.probes().await;
    pending(read.as_mut()).await;
    leader.receive(ack).unwrap();
    assert_eq!(read.await.unwrap(), at);
    let stats = leader.status().overlap;
    assert!(stats.eligible > 0);
    assert_eq!(stats.early_rounds, 0);
    drop(c.close().await);
}

#[tokio::test]
async fn early_quorum_still_waits_for_commit_sync_and_application() {
    for hint in [false, true] {
        let (mut c, flight, [a, b]) = Voters::prepared(hint).await;
        let leader = c.peers[&1].clone();
        let index = a.index;
        let syncs = c.journal.sync_stats().requests;
        let mut write = pin!(flight.finish());
        leader.receive(a).unwrap();
        if hint {
            // Arrive after the sync has started. The other iteration places
            // the request in the normal adjacent-event lookahead instead.
            until(|| c.journal.pending_flushes() == 1).await;
        }
        let mut point = pin!(leader.read_index_point());
        pending(point.as_mut()).await;
        let [ack, old] = c.probes().await;
        assert_eq!(ack.commit, if hint { index - 1 } else { index });
        // The other voter has not advertised its match at index yet.
        assert_eq!(old.commit, index - 1);
        assert_eq!(c.journal.pending_flushes(), 1);
        leader.receive(b).unwrap();
        let mut late = pin!(leader.read_index_point());
        let mut full = pin!(leader.read_index());
        pending(late.as_mut()).await;
        pending(full.as_mut()).await;
        leader.receive(ack).unwrap();
        tokio::task::yield_now().await;
        assert_eq!(leader.status().applied, index - 1);
        assert!(leader.log_range(index, index).await.is_err());
        pending(point.as_mut()).await;
        pending(write.as_mut()).await;
        {
            let (entered, release) = c.state.apply_gate.as_ref().unwrap();
            let mut applying = pin!(entered.notified());
            pending(applying.as_mut()).await;
            c.journal.resume_flush();
            timeout(Duration::from_secs(4), applying).await.unwrap();
            assert_eq!(c.journal.sync_stats().requests, syncs + 1);
            assert!(c.state.values.read().is_empty());
            pending(point.as_mut()).await;
            pending(write.as_mut()).await;
            release.notify_one();
        }
        let receipt = write.await.pop().unwrap().unwrap();
        assert_eq!(receipt.position.index, index);
        assert_eq!(point.await.unwrap(), receipt.position);
        assert_eq!(&*c.state.values.read(), &[7]);

        // A follower-consuming read must force full progress on both probes,
        // and neither it nor the late point read may reuse the first round.
        let [fresh, other] = c.probes().await;
        assert_ne!(old.get_context(), fresh.get_context());
        assert_eq!((fresh.commit, other.commit), (index, index));
        leader.receive(old).unwrap();
        leader.configuration_at(receipt.position).await.unwrap();
        pending(late.as_mut()).await;
        pending(full.as_mut()).await;
        leader.receive(fresh).unwrap();
        assert_eq!(late.await.unwrap(), receipt.position);
        assert_eq!(full.await.unwrap(), receipt.position);
        assert_eq!(c.journal.sync_stats().requests, syncs + 1);
        let overlap = leader.status().overlap;
        assert_eq!((overlap.early_rounds, overlap.proved_points), (1, 1));
        assert_eq!(overlap.ack_before_apply, 1);
        assert_eq!(overlap.early_hints > 0, hint);
        drop(c.close().await);
    }
}

#[tokio::test]
async fn only_one_bounded_batch_can_use_the_early_proof() {
    let (mut c, write, [a, b]) = Voters::prepared(true).await;
    let leader = c.peers[&1].clone();
    leader.receive(a).unwrap();
    let mut reads: Vec<_> = (0..65)
        .map(|_| Box::pin(leader.read_index_point()))
        .collect();
    for read in &mut reads {
        pending(read.as_mut()).await;
    }
    let mut next = reads.pop().unwrap();
    let [ack, _] = c.probes().await;
    // A cancellation after dispatch cannot silently admit the 65th reader.
    drop(reads.pop());
    leader.receive(b).unwrap();
    leader.receive(ack.clone()).unwrap();
    c.state.apply_gate.as_ref().unwrap().1.notify_one();
    c.journal.resume_flush();
    let at = write.finish().await.pop().unwrap().unwrap().position;
    for read in reads {
        assert_eq!(read.await.unwrap(), at);
    }
    leader.configuration_at(at).await.unwrap();
    pending(next.as_mut()).await;
    let [fresh, _] = c.probes().await;
    assert_ne!(ack.get_context(), fresh.get_context());
    leader.receive(fresh).unwrap();
    assert_eq!(next.await.unwrap(), at);
    assert_eq!(leader.status().counters.read_rounds, 2);
    drop(c.close().await);
}

#[tokio::test]
async fn a_queued_transfer_blocks_lookahead_to_a_later_point_read() {
    let (mut c, write, [a, _]) = Voters::prepared(true).await;
    let leader = c.peers[&1].clone();
    leader.receive(a).unwrap();
    let mut transfer = pin!(leader.transfer(2));
    pending(transfer.as_mut()).await;
    let mut read = pin!(leader.read_index_point());
    pending(read.as_mut()).await;
    until(|| c.journal.pending_flushes() == 1).await;
    c.state.apply_gate.as_ref().unwrap().1.notify_one();
    c.journal.resume_flush();
    write.finish().await.pop().unwrap().unwrap();
    transfer.await.unwrap();
    // A wrongly prefetched ReadIndex would put a heartbeat on the wire
    // before the transfer's TimeoutNow, even if it later failed the fence.
    let first = timeout(Duration::from_secs(4), c.rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.message.get_msg_type(), MessageType::MsgTimeoutNow);
    assert_eq!(first.message.to, 2);
    drop(c.close().await);
    assert!(read.await.is_err());
}

#[tokio::test]
async fn missing_read_votes_do_not_hold_writes_and_transfer_invalidates_the_probe() {
    let (mut c, write, [a, _]) = Voters::prepared(true).await;
    let leader = c.peers[&1].clone();
    leader.receive(a).unwrap();
    let mut read = pin!(leader.read_index_point());
    pending(read.as_mut()).await;
    let [ack, _] = c.probes().await;
    c.state.apply_gate.as_ref().unwrap().1.notify_one();
    c.journal.resume_flush();
    let at = write.finish().await.pop().unwrap().unwrap().position;
    pending(read.as_mut()).await;
    // Keep the transfer's TimeoutNow off the wire. The term is unchanged,
    // so a term-only check would incorrectly release this proof.
    leader.transfer(2).await.unwrap();
    leader.receive(ack).unwrap();
    leader.configuration_at(at).await.unwrap();
    assert_eq!(leader.status().transferring_to, Some(2));
    assert!(
        timeout(Duration::from_secs(2), read)
            .await
            .unwrap()
            .is_err()
    );
    drop(c.close().await);
}

#[tokio::test]
async fn a_pending_membership_change_invalidates_an_earlier_point_probe() {
    let (mut c, write, [a, b]) = Voters::prepared(true).await;
    let leader = c.peers[&1].clone();
    let config = leader.status().config_index;
    leader.receive(a).unwrap();
    let mut read = pin!(leader.read_index_point());
    pending(read.as_mut()).await;
    let [ack, _] = c.probes().await;
    leader.receive(b).unwrap();
    let mut learner = ConfChangeSingle {
        node_id: 4,
        ..Default::default()
    };
    learner.set_change_type(ConfChangeType::AddLearnerNode);
    let mut cc = ConfChangeV2::default();
    cc.mut_changes().push(learner);
    let mut change = pin!(leader.change(cc));
    pending(change.as_mut()).await;
    c.state.apply_gate.as_ref().unwrap().1.notify_one();
    c.journal.resume_flush();
    let at = write.finish().await.pop().unwrap().unwrap().position;

    // Withhold the new entry's append acknowledgements while processing
    // the delayed proof. Both term and applied configuration still match.
    let [vote, _] = c.replies(MsgAppendResponse, at.index).await;
    leader.receive(ack).unwrap();
    leader.configuration_at(at).await.unwrap();
    let s = leader.status();
    assert_eq!((s.term, s.config_index), (at.term, config));
    assert_eq!((s.stable, s.applied), (at.index + 1, at.index));
    assert!(s.serving && s.learners.is_empty());
    pending(change.as_mut()).await;
    assert!(
        timeout(Duration::from_secs(2), read)
            .await
            .unwrap()
            .is_err()
    );

    leader.receive(vote).unwrap();
    let applied = change.await.unwrap();
    assert_eq!(applied.index, at.index + 1);
    until(|| leader.status().learners == [4]).await;
    drop(c.close().await);
}

#[tokio::test]
async fn queued_leadership_loss_precedes_the_proof_response() {
    let (mut c, write, [a, _]) = Voters::prepared(true).await;
    let leader = c.peers[&1].clone();
    leader.receive(a).unwrap();
    let mut read = pin!(leader.read_index_point());
    pending(read.as_mut()).await;
    let [ack, _] = c.probes().await;
    let term = ack.term + 1;
    let mut heartbeat = Message {
        from: 3,
        to: 1,
        term,
        ..Message::default()
    };
    heartbeat.set_msg_type(MessageType::MsgHeartbeat);
    leader.receive(heartbeat).unwrap();
    leader.receive(ack).unwrap();
    c.state.apply_gate.as_ref().unwrap().1.notify_one();
    c.journal.resume_flush();
    let at = write.finish().await.pop().unwrap().unwrap().position;
    assert!(read.await.is_err());
    until(|| leader.status().term == term).await;
    assert_eq!(leader.status().applied, at.index);
    assert_eq!(&*c.state.values.read(), &[7]);
    drop(c.close().await);
}

#[tokio::test]
async fn commit_or_apply_failure_during_probe_reopens_at_the_durable_prefix() {
    for disk_failure in [true, false] {
        let (mut c, write, [a, _]) = Voters::prepared(true).await;
        let index = a.index;
        let leader = c.peers[&1].clone();
        leader.receive(a).unwrap();
        let mut read = pin!(leader.read_index_point());
        pending(read.as_mut()).await;
        let [ack, _] = c.probes().await;
        leader.receive(ack).unwrap();
        if disk_failure {
            c.journal.fail_writes();
        } else {
            c.state.reject.store(true, Ordering::Relaxed);
            c.state.apply_gate.as_ref().unwrap().1.notify_one();
        }
        c.journal.resume_flush();
        assert!(matches!(
            write.finish().await[0],
            Err(DbError::CommitOutcomeUnknown(_))
        ));
        assert!(read.await.is_err());
        assert!(leader.status().fault.is_some());
        assert!(c.state.values.read().is_empty());
        let dir = c.close().await;
        // Even on a failed HS sync the actual log entry was already stable.
        // Only the successfully persisted commit can authorize replay.
        let (tx, _rx) = mpsc::channel(32);
        let state = Arc::new(Prefix::default());
        let restarted = Peer::start(
            Journal::open(&dir.path().join("1")).unwrap(),
            data_replica(1),
            false,
            state.clone(),
            tx,
            settings(),
        )
        .await
        .unwrap();
        let s = restarted.status();
        assert_eq!(s.stable, index);
        assert_eq!(s.applied, index - u64::from(disk_failure));
        assert_eq!(s.committed, s.applied);
        assert_eq!(
            &*state.values.read(),
            if disk_failure { &[][..] } else { &[7][..] }
        );
        restarted.shutdown().await;
    }
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn killed_during_early_proof_replays_the_synced_commit_once() {
    use std::os::unix::process::ExitStatusExt;
    const CUT: &str = "SIMPLEDB_TEST_OVERLAP_CUT";
    if let Ok(cut) = std::env::var(CUT) {
        let after_apply = cut == "before-reply";
        let (mut c, flight, [a, _]) = Voters::prepared(true).await;
        let leader = c.peers[&1].clone();
        let index = a.index;
        let term = a.term;
        leader.receive(a).unwrap();
        let mut read = pin!(leader.read_index_point());
        pending(read.as_mut()).await;
        let [ack, _] = c.probes().await;
        leader.receive(ack).unwrap();
        assert_eq!(c.journal.pending_flushes(), 1);
        let reached = c.journal.arm_crash_cut(after_apply);
        c.state.apply_gate.as_ref().unwrap().1.notify_one();
        let journal = c.journal.clone();
        let _flush = tokio::task::spawn_blocking(move || journal.resume_flush());
        reached.notified().await;
        let mut write = pin!(flight.finish());
        pending(write.as_mut()).await;
        pending(read.as_mut()).await;
        assert_eq!(
            &*c.state.values.read(),
            if after_apply { &[7][..] } else { &[][..] }
        );
        // Publish the location only after checking both reply channels. A
        // graceful shutdown would let the blocked driver finish the Ready.
        let root = std::env::temp_dir();
        let info = serde_json::to_vec(&(c.dir.path().join("1"), index, term)).unwrap();
        std::fs::write(root.join("cut.tmp"), info).unwrap();
        std::fs::rename(root.join("cut.tmp"), root.join("cut")).unwrap();
        std::future::pending::<()>().await;
        unreachable!();
    }

    for cut in ["before-notify", "before-reply"] {
        let root = tempfile::tempdir().unwrap();
        let mut child = Process(
            Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "tests::overlap::killed_during_early_proof_replays_the_synced_commit_once",
                    "--nocapture",
                ])
                .env(CUT, cut)
                .env("TMPDIR", root.path())
                .spawn()
                .unwrap(),
        );
        let marker = root.path().join("cut");
        until(|| {
            assert!(
                child.0.try_wait().unwrap().is_none(),
                "child exited before {cut}"
            );
            marker.exists()
        })
        .await;
        child.0.kill().unwrap();
        assert_eq!(child.0.wait().unwrap().signal(), Some(9));
        let (path, index, term): (std::path::PathBuf, u64, u64) =
            serde_json::from_slice(&std::fs::read(marker).unwrap()).unwrap();
        let state = Arc::new(Prefix::default());
        let (tx, _rx) = mpsc::channel(16);
        let recovered = Peer::start(
            Journal::open(&path).unwrap(),
            data_replica(1),
            false,
            state.clone(),
            tx,
            settings(),
        )
        .await
        .unwrap();
        let s = recovered.status();
        assert_eq!(
            (s.term, s.stable, s.committed, s.applied),
            (term, index, index, index)
        );
        assert_eq!(&*state.values.read(), &[7]);
        assert!(!s.serving);
        recovered.shutdown().await;
    }
}
