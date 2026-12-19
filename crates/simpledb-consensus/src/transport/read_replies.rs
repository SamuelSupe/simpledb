//! A waiter can claim only a heartbeat reply already emitted by the driver.
//! Ordinary messages, late responses and responses to legacy callers keep
//! using the normal outbound dispatcher.
use super::*;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tokio::sync::{SemaphorePermit, oneshot};

const MAX_WAITERS: usize = 256;
const MAX_WAIT: Duration = Duration::from_millis(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd)]
pub(super) struct Probe {
    group: u64,
    leader: u64,
    follower: u64,
    term: u64,
    context: [u8; 16],
}
impl Probe {
    pub(super) fn request(group: u64, m: &Message) -> Option<Self> {
        (m.get_msg_type() == MessageType::MsgHeartbeat)
            .then(|| Self::key(group, m, m.from, m.to))?
    }
    pub(super) fn response(group: u64, m: &Message) -> Option<Self> {
        (m.get_msg_type() == MessageType::MsgHeartbeatResponse)
            .then(|| Self::key(group, m, m.to, m.from))?
    }
    fn key(group: u64, m: &Message, leader: u64, follower: u64) -> Option<Self> {
        if m.term == 0
            || m.reject
            || m.request_snapshot != 0
            || m.has_snapshot()
            || !m.get_entries().is_empty()
            || m.compute_size() as usize > READ_LIMIT - 24
        {
            return None;
        }
        Some(Self {
            group,
            leader,
            follower,
            term: m.term,
            context: m.get_context().try_into().ok()?,
        })
    }
}

pub(super) struct ReadReplies {
    enabled: AtomicBool,
    accepted: AtomicU64,
    outgoing: Semaphore,
    waiters: Mutex<BTreeMap<Probe, Option<oneshot::Sender<Delivery>>>>,
}
impl Default for ReadReplies {
    fn default() -> Self {
        Self {
            enabled: AtomicBool::new(false),
            accepted: AtomicU64::new(0),
            // At most a quarter of the existing control permits may wait
            // for a remote driver. No append or snapshot permits are used.
            outgoing: Semaphore::new(256),
            waiters: Mutex::default(),
        }
    }
}
impl ReadReplies {
    pub(super) fn enable(&self) {
        self.enabled.store(true, Ordering::Relaxed);
    }
    pub(super) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }
    pub(super) fn accepted(&self) {
        self.accepted.fetch_add(1, Ordering::Relaxed);
    }
    pub(super) fn count(&self) -> u64 {
        self.accepted.load(Ordering::Relaxed)
    }
    pub(super) fn outgoing(&self) -> Option<SemaphorePermit<'_>> {
        self.outgoing.try_acquire().ok()
    }
    pub(super) fn register(&self, key: Probe) -> Option<Waiter<'_>> {
        if !self.enabled() {
            return None;
        }
        let mut pending = self.waiters.lock();
        if pending.len() >= MAX_WAITERS || pending.contains_key(&key) {
            return None;
        }
        let (tx, rx) = oneshot::channel();
        pending.insert(key, Some(tx));
        Some(Waiter {
            owner: self,
            key,
            rx,
        })
    }
    pub(super) fn deliver(
        &self,
        packet: Outbound,
        fallback: &mpsc::WeakSender<Outbound>,
    ) -> Option<Outbound> {
        let Some(key) = Probe::response(packet.group, &packet.message) else {
            return Some(packet);
        };
        // Leave a tombstone until the receiver drops so a duplicate probe
        // cannot install a replacement waiter during handoff.
        let Some(tx) = self.waiters.lock().get_mut(&key).and_then(Option::take) else {
            return Some(packet);
        };
        match tx.send(Delivery {
            packet: Some(packet),
            fallback: fallback.clone(),
        }) {
            Ok(()) => None,
            Err(mut d) => d.packet.take(),
        }
    }
}

pub(super) struct Waiter<'a> {
    owner: &'a ReadReplies,
    key: Probe,
    rx: oneshot::Receiver<Delivery>,
}
impl Waiter<'_> {
    pub(super) async fn wait(mut self) -> Option<Delivery> {
        tokio::time::timeout(MAX_WAIT, &mut self.rx)
            .await
            .ok()?
            .ok()
    }
}
impl Drop for Waiter<'_> {
    fn drop(&mut self) {
        self.owner.waiters.lock().remove(&self.key);
    }
}

pub(super) struct Delivery {
    packet: Option<Outbound>,
    fallback: mpsc::WeakSender<Outbound>,
}
impl Delivery {
    pub(super) fn message(&self) -> &Message {
        &self.packet.as_ref().expect("pending reply").message
    }
    pub(super) fn complete(&mut self) {
        self.packet.take();
    }
}
impl Drop for Delivery {
    fn drop(&mut self) {
        // Cancellation may race a successful oneshot send. Hand ownership
        // back to the same bounded queue, including the original byte charge.
        if let Some(packet) = self.packet.take()
            && let Some(tx) = self.fallback.upgrade()
            && let Err(e) = tx.try_send(packet)
        {
            let lost = e.into_inner();
            lost.source.feedback(lost.message.to, false, false);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn heartbeat() -> Message {
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgHeartbeat);
        m.from = 1;
        m.to = 2;
        m.term = 5;
        m.set_context(vec![9; 16].into());
        m
    }

    #[tokio::test]
    async fn only_the_exact_probe_claims_a_bounded_waiter() {
        let table = ReadReplies::default();
        let mut m = heartbeat();
        let probe = Probe::request(2, &m).unwrap();
        assert!(table.register(probe).is_none());
        table.enable();
        let waiter = table.register(probe).unwrap();
        assert!(table.register(probe).is_none());
        m.set_msg_type(MessageType::MsgHeartbeatResponse);
        m.from = 2;
        m.to = 1;
        assert_eq!(Some(probe), Probe::response(2, &m));
        assert_ne!(Some(probe), Probe::response(3, &m));
        m.term += 1;
        assert_ne!(Some(probe), Probe::response(2, &m));
        m.term -= 1;
        m.set_context(vec![8; 16].into());
        assert_ne!(Some(probe), Probe::response(2, &m));
        m.clear_context();
        assert!(Probe::response(2, &m).is_none());
        assert!(waiter.wait().await.is_none());
        let waits = (0..MAX_WAITERS)
            .map(|i| {
                table
                    .register(Probe {
                        term: i as u64 + 1,
                        ..probe
                    })
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let other = Probe { term: 999, ..probe };
        assert!(table.register(other).is_none());
        drop(waits);
        assert!(table.register(other).is_some());
    }

    #[tokio::test]
    async fn a_cancelled_http_waiter_returns_the_reply_and_its_byte_permit() {
        let spec = ClusterSpec::parse(include_bytes!(
            "../../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (tx, mut rx) = mpsc::channel(4);
        let peer = Peer::start(
            crate::Journal::open(dir.path()).unwrap(),
            crate::Replica {
                peer: 2,
                group: spec.groups().nth(1).unwrap(),
                identity: spec.identity,
                learner: false,
            },
            true,
            Arc::new(super::super::tests::Echo),
            tx.clone(),
            crate::Settings::default(),
        )
        .await
        .unwrap();
        let budget = Arc::new(Semaphore::new(1));
        let table = ReadReplies::default();
        table.enable();
        let mut m = heartbeat();
        let key = Probe::request(2, &m).unwrap();
        let waiter = table.register(key).unwrap();
        m.set_msg_type(MessageType::MsgHeartbeatResponse);
        m.from = 2;
        m.to = 1;
        let packet = Outbound {
            group: 2,
            probe: None,
            source: peer.clone(),
            message: m,
            _bytes: budget.clone().try_acquire_owned().unwrap(),
        };
        assert!(table.deliver(packet, &tx.downgrade()).is_none());
        drop(waiter);
        let pending = rx.try_recv().unwrap();
        assert_eq!(Probe::response(2, &pending.message), Some(key));
        assert_eq!(budget.available_permits(), 0);
        drop(pending);
        assert_eq!(budget.available_permits(), 1);
        peer.shutdown().await;
    }
}
