//! Only a known, contiguous prefix of new Balanced 1PC writes may open
//! this window. A successor's commit bound is strictly above the first.
//! The worker revokes it before releasing the sequencer or fencing.
use super::*;
use simpledb_storage::engine::native::DataView;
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
    #[test]
    fn a_proof_cannot_cross_configuration_or_application() {
        let mut bound = Bound {
            deadline: tokio::time::Instant::now() + Duration::from_secs(1),
            term: 7,
            min_commit: 19,
            round: 2,
        };
        let at = Position {
            group: Uuid::new_v4(),
            term: 7,
            index: 22,
        };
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
