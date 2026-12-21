//! Only a known, contiguous prefix of new Balanced 1PC writes may open
//! this window. A successor's commit bound is strictly above the first.
//! The worker revokes it before releasing the sequencer or fencing.
use super::*;
use simpledb_storage::engine::native::DataView;
pub(in crate::native::data) enum Order<'a, T> {
    Bound(T),
    Turn(tokio::sync::RwLockReadGuard<'a, u64>),
}

pub(in crate::native::data) enum BindAttempt<T> {
    Bound(T),
    Validating,
    Fallback,
}

/// Keep the FIFO position while a *fresh* proof is in flight. If the
/// sequencer becomes available first, a stalled quorum must not pin it.
/// Dropping this future also cancels the reservation, including on errors.
pub(in crate::native::data) async fn order_point_retry<T>(
    serial: &tokio::sync::RwLock<u64>,
    proof: impl Future<Output = DbResult<Position>>,
    mut bind: impl FnMut(Position) -> BindAttempt<T>,
    queue: bool,
) -> DbResult<(Position, Instant, Order<'_, T>, bool)> {
    let mut turn = std::pin::pin!(serial.read());
    let mut proof = std::pin::pin!(proof);
    let mut yielded = false;
    let at = if queue {
        tokio::select! {
            biased;
            at = &mut proof => at?,
            guard = &mut turn => {
                match tokio::time::timeout(Duration::from_millis(1), &mut proof).await {
                    Ok(at) => return Ok((at?, Instant::now(), Order::Turn(guard), false)),
                    Err(_) => {
                        drop(guard);
                        yielded = true;
                        turn.set(serial.read());
                        proof.await?
                    }
                }
            }
        }
    } else {
        proof.await?
    };
    let proved = Instant::now();
    for attempt in 0..4 {
        match bind(at) {
            BindAttempt::Bound(view) => {
                return Ok((at, proved, Order::Bound(view), yielded));
            }
            BindAttempt::Validating if attempt < 3 => {
                // Wave validation lasts ~20-40us before entering `InFlight`; wait briefly
                // while racing `serial.read()` so concurrent point reads bind lock-free
                // instead of stalling for a full 4-5ms Raft write wave.
                tokio::select! {
                    biased;
                    guard = &mut turn => {
                        return Ok((at, proved, Order::Turn(guard), yielded));
                    }
                    _ = tokio::time::sleep(Duration::from_micros(40)) => {}
                }
            }
            BindAttempt::Validating | BindAttempt::Fallback => break,
        }
    }
    Ok((at, proved, Order::Turn(turn.await), yielded))
}

#[cfg(test)]
pub(in crate::native::data) async fn order_point<T>(
    serial: &tokio::sync::RwLock<u64>,
    proof: impl Future<Output = DbResult<Position>>,
    bind: impl FnOnce(Position) -> Option<T>,
    queue: bool,
) -> DbResult<(Position, Instant, Order<'_, T>, bool)> {
    let mut bind = Some(bind);
    order_point_retry(
        serial,
        proof,
        |at| match bind.take().and_then(|f| f(at)) {
            Some(v) => BindAttempt::Bound(v),
            None => BindAttempt::Fallback,
        },
        queue,
    )
    .await
}

struct Bound {
    deadline: tokio::time::Instant,
    term: u64,
    min_commit: u64,
    round: u64,
    keys: BTreeSet<Bytes>,
}
#[derive(Default)]
enum PointState {
    #[default]
    Idle,
    Validating,
    InFlight(Bound),
}
#[derive(Default)]
pub(super) struct Points(parking_lot::Mutex<PointState>);
pub(super) struct WriteGuard<'a>(&'a Points);
impl Drop for WriteGuard<'_> {
    fn drop(&mut self) {
        *self.0.0.lock() = PointState::Idle;
    }
}
pub(super) struct Window<'a>(&'a Points);
impl Drop for Window<'_> {
    fn drop(&mut self) {
        let mut g = self.0.0.lock();
        if matches!(*g, PointState::InFlight(_)) {
            *g = PointState::Validating;
        }
    }
}
impl Window<'_> {
    /// Atomically register a speculative successor wave's write keys before submission.
    /// Returns false if a concurrent reader already observed a timestamp >= first_commit.
    pub(super) fn extend_keys(
        &self,
        keys: &BTreeSet<Bytes>,
        first_commit: u64,
        m: &DataMachine,
    ) -> bool {
        let mut guard = self.0.0.lock();
        let PointState::InFlight(bound) = &mut *guard else {
            return false;
        };
        if m.max_read() >= first_commit {
            return false;
        }
        bound.keys.extend(keys.iter().cloned());
        true
    }
}
impl Points {
    pub(super) fn begin_write(&self) -> WriteGuard<'_> {
        *self.0.lock() = PointState::Validating;
        WriteGuard(self)
    }
    pub(super) fn open(
        &self,
        term: u64,
        min_commit: u64,
        round: u64,
        deadline: tokio::time::Instant,
        keys: BTreeSet<Bytes>,
    ) -> Window<'_> {
        *self.0.lock() = PointState::InFlight(Bound {
            deadline,
            term,
            min_commit,
            round,
            keys,
        });
        Window(self)
    }
}
impl Bound {
    #[cfg(test)]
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
    #[inline]
    fn covers_fast(&self, at: Position, peer: &Peer, latest: u64) -> bool {
        if tokio::time::Instant::now() >= self.deadline
            || self.term != at.term
            || latest > at.index
            || !peer.is_serving_leader()
            || !peer.is_leader_fast()
            || peer.current_term() != at.term
            || peer.is_transferring()
            || peer.has_outgoing()
            || peer.config_index() > at.index
            || !peer.is_healthy_fast()
        {
            return false;
        }
        let applied = peer.applied_index();
        let stable = peer.stable_index().max(applied);
        let committed = peer.committed_index().max(applied);
        applied >= at.index && stable >= applied && committed >= applied
    }
}
#[inline]
fn covers_idle_fast(at: Position, peer: &Peer, latest: u64) -> bool {
    if latest > at.index
        || !peer.is_serving_leader()
        || !peer.is_leader_fast()
        || peer.current_term() != at.term
        || peer.is_transferring()
        || peer.has_outgoing()
        || peer.config_index() > at.index
        || !peer.is_healthy_fast()
    {
        return false;
    }
    let applied = peer.applied_index();
    let stable = peer.stable_index().max(applied);
    let committed = peer.committed_index().max(applied);
    applied >= at.index && stable >= applied && committed >= applied
}

#[inline]
fn maybe_advance_lease_index(at: &mut Position, peer: &Peer, latest: u64) {
    if latest > at.index
        && peer.has_valid_lease()
        && peer.is_serving_leader()
        && peer.is_leader_fast()
        && peer.current_term() == at.term
        && peer.config_index() <= at.index
        && !peer.is_transferring()
        && !peer.has_outgoing()
        && peer.is_healthy_fast()
    {
        let applied = peer.applied_index();
        let committed = peer.committed_index();
        if applied >= latest && committed >= applied {
            at.index = applied;
        }
    }
}

impl Writer {
    pub(in crate::native::data) fn bind_point_attempt(
        &self,
        m: &DataMachine,
        peer: &Peer,
        mut at: Position,
        a: &Access,
        key: &Bytes,
    ) -> BindAttempt<DataView> {
        let active = self.points.0.lock();
        match &*active {
            PointState::Validating => BindAttempt::Validating,
            PointState::Idle => {
                // No writer holds `slot.serial.write()` (even if a writer is waiting in the
                // fair `RwLock` FIFO). Binding under `self.points` ensures `m.observe(a.ts)`
                // happens strictly before any writer can transition to `Validating`.
                let cur = m.cursor();
                if cur.read_floor < a.ts
                    || cur
                        .clock
                        .is_none_or(|c| c.exclusive < a.proof.exclusive)
                {
                    self.metrics.lock().point_wait_floor += 1;
                    return BindAttempt::Fallback;
                }
                let changes = m.subscribe();
                let latest = *changes.borrow();
                maybe_advance_lease_index(&mut at, peer, latest);
                if !covers_idle_fast(at, peer, latest)
                    || cur.activated.is_none()
                    || cur.protected_index == 0
                    || cur.closing.is_some()
                    || m.check_point_pending(a, key).is_err()
                {
                    self.metrics.lock().point_wait_prefix += 1;
                    return BindAttempt::Fallback;
                }
                let Ok(view) = m.certified_view(a, &cur) else {
                    return BindAttempt::Fallback;
                };
                m.observe(a.ts);
                let latest2 = *changes.borrow();
                maybe_advance_lease_index(&mut at, peer, latest2);
                if !covers_idle_fast(at, peer, latest2)
                    || m.cursor().last_changed != cur.last_changed
                {
                    self.metrics.lock().point_wait_prefix += 1;
                    return BindAttempt::Fallback;
                }
                self.metrics.lock().concurrent_points += 1;
                BindAttempt::Bound(view)
            }
            PointState::InFlight(bound) => {
                if a.ts >= bound.min_commit && bound.keys.contains(key) {
                    self.metrics.lock().point_wait_visible += 1;
                    return BindAttempt::Fallback;
                }
                let cur = m.cursor();
                if cur.read_floor < a.ts
                    || cur
                        .clock
                        .is_none_or(|c| c.exclusive < a.proof.exclusive)
                {
                    self.metrics.lock().point_wait_floor += 1;
                    return BindAttempt::Fallback;
                }
                let changes = m.subscribe();
                let latest = *changes.borrow();
                maybe_advance_lease_index(&mut at, peer, latest);
                if !bound.covers_fast(at, peer, latest)
                    || cur.round != bound.round
                    || cur.activated.is_none()
                    || cur.protected_index == 0
                    || cur.closing.is_some()
                    || m.check_point_pending(a, key).is_err()
                {
                    self.metrics.lock().point_wait_prefix += 1;
                    return BindAttempt::Fallback;
                }
                let Ok(view) = m.certified_view(a, &cur) else {
                    return BindAttempt::Fallback;
                };
                m.observe(a.ts);
                let latest2 = *changes.borrow();
                maybe_advance_lease_index(&mut at, peer, latest2);
                if !bound.covers_fast(at, peer, latest2)
                    || m.cursor().last_changed != cur.last_changed
                {
                    self.metrics.lock().point_wait_prefix += 1;
                    return BindAttempt::Fallback;
                }
                self.metrics.lock().concurrent_points += 1;
                BindAttempt::Bound(view)
            }
        }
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
        let serial = tokio::sync::RwLock::new(7);
        let writer = serial.write().await;
        let (tx, rx) = tokio::sync::oneshot::channel();
        let proof = async { rx.await.unwrap() };
        let mut read = std::pin::pin!(order_point(&serial, proof, |_| None::<()>, true));
        let mut next = std::pin::pin!(serial.write());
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
        let serial = tokio::sync::RwLock::new(7);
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
            guard = tokio::time::timeout(Duration::from_secs(1), serial.write()) => guard.unwrap()
        };
        tx.send(Err(DbError::WriterFenced)).unwrap();
        assert!(matches!(read.await, Err(DbError::WriterFenced)));
        drop(guard);
        assert!(serial.try_write().is_ok());
    }

    #[test]
    fn a_proof_cannot_cross_configuration_or_application() {
        let mut bound = Bound {
            deadline: tokio::time::Instant::now() + Duration::from_secs(1),
            term: 7,
            min_commit: 19,
            round: 2,
            keys: BTreeSet::new(),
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
