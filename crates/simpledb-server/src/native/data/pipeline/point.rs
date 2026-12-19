//! Only a known, contiguous prefix of new Balanced 1PC writes may open
//! this window. A successor's commit bound is strictly above the first.
//! The worker revokes it before releasing the sequencer or fencing.
use super::*;
use simpledb_storage::engine::native::DataView;
pub(in crate::native::data) enum Order<'a, T> {
    Bound(T),
    Turn(tokio::sync::MutexGuard<'a, u64>),
}

/// Keep the FIFO position while a *fresh* proof is in flight. If the
/// sequencer becomes available first, a stalled quorum must not pin it.
/// Dropping this future also cancels the reservation, including on errors.
pub(in crate::native::data) async fn order_point<T>(
    serial: &Mutex<u64>,
    proof: impl Future<Output = DbResult<Position>>,
    bind: impl FnOnce(Position) -> Option<T>,
    queue: bool,
) -> DbResult<(Position, Instant, Order<'_, T>, bool)> {
    let mut turn = std::pin::pin!(serial.lock());
    let mut proof = std::pin::pin!(proof);
    let mut yielded = false;
    let at = if queue {
        tokio::select! {
            biased;
            at = &mut proof => at?,
            guard = &mut turn => {
                // Wait only for an already issued proof. On a slow network
                // keep that same proof and rejoin the queue after it returns.
                match tokio::time::timeout(Duration::from_millis(1), &mut proof).await {
                    Ok(at) => return Ok((at?, Instant::now(), Order::Turn(guard), false)),
                    Err(_) => {
                        drop(guard);
                        yielded = true;
                        turn.set(serial.lock());
                        proof.await?
                    }
                }
            }
        }
    } else {
        proof.await?
    };
    let proved = Instant::now();
    let order = match bind(at) {
        Some(view) => Order::Bound(view),
        None => Order::Turn(turn.await),
    };
    Ok((at, proved, order, yielded))
}

struct Bound {
    deadline: tokio::time::Instant,
    term: u64,
    min_commit: u64,
    round: u64,
}
#[derive(Default)]
pub(super) struct Points(parking_lot::Mutex<Option<Bound>>);
pub(super) struct Window<'a>(&'a Points);
impl Drop for Window<'_> {
    fn drop(&mut self) {
        *self.0.0.lock() = None
    }
}
impl Points {
    pub(super) fn open(
        &self,
        term: u64,
        min_commit: u64,
        round: u64,
        deadline: tokio::time::Instant,
    ) -> Window<'_> {
        *self.0.lock() = Some(Bound {
            deadline,
            term,
            min_commit,
            round,
        });
        Window(self)
    }
}
impl Bound {
    fn covers(&self, at: Position, progress: &simpledb_consensus::Status, latest: u64) -> bool {
        tokio::time::Instant::now() < self.deadline
            && self.term == at.term
            && progress.term == at.term
            && progress.serving
            && progress.is_leader()
            && progress.transferring_to.is_none()
            && progress.outgoing.is_empty()
            && progress.config_index <= at.index
            && progress.applied >= at.index
            && latest <= at.index
            && progress.stable >= progress.applied
            && progress.committed >= progress.applied
    }
}
impl Writer {
    pub(in crate::native::data) fn bind_point(
        &self,
        m: &DataMachine,
        peer: &Peer,
        at: Position,
        a: &Access,
        key: &Bytes,
    ) -> Option<DataView> {
        let active = self.points.0.lock();
        let bound = active.as_ref()?;
        if a.ts >= bound.min_commit {
            self.metrics.lock().point_wait_visible += 1;
            return None;
        }
        let cur = m.cursor();
        if cur.read_floor < a.ts
            || cur
                .clock
                .is_none_or(|c| c.exclusive < a.proof.exclusive || c.revision < a.proof.revision)
        {
            self.metrics.lock().point_wait_floor += 1;
            return None;
        }
        let changes = m.subscribe();
        if !bound.covers(at, &peer.status(), *changes.borrow())
            || cur.round != bound.round
            || cur.activated.is_none()
            || cur.protected_index == 0
            || cur.closing.is_some()
            || m.check_point_pending(a, key).is_err()
        {
            self.metrics.lock().point_wait_prefix += 1;
            return None;
        }
        let view = m.certified_view(a, &cur).ok()?;
        m.observe(a.ts);
        if !bound.covers(at, &peer.status(), *changes.borrow())
            || m.cursor().last_changed != cur.last_changed
        {
            self.metrics.lock().point_wait_prefix += 1;
            return None;
        }
        self.metrics.lock().concurrent_points += 1;
        Some(view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn index() -> Position {
        Position {
            group: Uuid::new_v4(),
            term: 7,
            index: 22,
        }
    }

    #[tokio::test]
    async fn a_reader_keeps_its_turn_when_the_proof_arrives_before_apply() {
        let serial = Mutex::new(7);
        let writer = serial.lock().await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let proof = async { rx.await.unwrap() };
        let mut read = std::pin::pin!(order_point(&serial, proof, |_| None::<()>, true));
        let mut next = std::pin::pin!(serial.lock());
        // Poll both queue entries before completing the original write.
        tokio::select! {
            biased;
            _ = &mut read => panic!("read without proof"),
            _ = &mut next => panic!("writer overtook current owner"),
            _ = tokio::task::yield_now() => {}
        }
        let at = index();
        tx.send(Ok(at)).unwrap();
        drop(writer);
        tokio::select! {
            _ = &mut next => panic!("lost FIFO position while obtaining proof"),
            result = &mut read => {
                let (seen, _, Order::Turn(_guard), false) = result.unwrap() else {panic!()};
                assert_eq!(seen, at);
            }
        }
    }

    #[tokio::test]
    async fn a_stalled_quorum_yields_to_a_writer_and_never_binds_on_error() {
        let serial = Mutex::new(7);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let proof = async { rx.await.unwrap() };
        let mut read = std::pin::pin!(order_point::<()>(
            &serial,
            proof,
            |_| panic!("bound without a proof"),
            true
        ));
        let guard = tokio::select! {
            biased;
            _ = &mut read => panic!("read without proof"),
            guard = tokio::time::timeout(Duration::from_secs(1), serial.lock()) => guard.unwrap()
        };
        tx.send(Err(DbError::WriterFenced)).unwrap();
        assert!(matches!(read.await, Err(DbError::WriterFenced)));
        drop(guard);
        assert!(serial.try_lock().is_ok());
    }

    #[test]
    fn a_proof_cannot_cross_configuration_or_application() {
        let mut bound = Bound {
            deadline: tokio::time::Instant::now() + Duration::from_secs(1),
            term: 7,
            min_commit: 19,
            round: 2,
        };
        let at = index();
        let mut s = simpledb_consensus::Status {
            term: 7,
            leader: 1,
            peer: 1,
            serving: true,
            applied: 23,
            committed: 23,
            stable: 23,
            config_index: 21,
            ..Default::default()
        };
        assert!(bound.covers(at, &s, 22));
        assert!(!bound.covers(at, &s, 23));
        s.config_index = 23;
        assert!(!bound.covers(at, &s, 22));
        s.config_index = 21;
        s.term = 8;
        assert!(!bound.covers(at, &s, 22));
        s.term = 7;
        bound.deadline = tokio::time::Instant::now();
        assert!(!bound.covers(at, &s, 22));
    }
}
