//! Deterministic reservation state for Meta-Raft and volatile consumption by one leader.
use serde::{Deserialize, Serialize};
use simpledb_common::{
    DbError, DbResult,
    native::{ClockGuard, Identity, Position},
    timestamp::{TSO_LOGICAL_BITS, TSO_MAX_PHYSICAL_MS},
};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Request {
    pub batch: Uuid,
    pub process: Uuid,
    pub term: u64,
    pub physical_ms: u64,
    pub floor: u64,
    pub count: u32,
    pub ids: u32,
    pub logged: bool,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Window {
    pub request: Request,
    pub position: Position,
    pub start: u64,
    pub end: u64,
    pub first_id: u64,
    pub proof: ClockGuard,
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Ticket {
    /// No new participants until every stream has durably closed the prior round.
    /// Reads can proceed. S3 publication happens after this barrier.
    pub sealing: bool,
    pub first: u64,
    pub count: u32,
    pub first_id: u64,
    pub guard: ClockGuard,
    pub round: u64,
    pub schema: u64,
    pub barrier: Position,
}
impl Ticket {
    pub fn last(self) -> u64 {
        self.first + (u64::from(self.count) - 1) * 2
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Clock {
    pub next: u64,
    pub next_id: u64,
    pub latest: Option<Window>,
    // The comparison path logs each distinct request and its answer.
    logged: BTreeMap<Uuid, Window>,
}
fn exhausted() -> DbError {
    DbError::ServerBusy("no protected TSO or ID range remaining".into())
}
fn start_of(now: u64, floor: u64, next: u64) -> DbResult<u64> {
    if now > TSO_MAX_PHYSICAL_MS {
        return Err(exhausted());
    }
    let lower = floor.checked_add(2).ok_or_else(exhausted)? & !1;
    Ok((now << TSO_LOGICAL_BITS).max(lower).max(next))
}
impl Clock {
    pub fn skip(&mut self, ts: u64, ids: u64) -> DbResult<()> {
        self.next = self.next.max(ts.checked_add(1).ok_or_else(exhausted)? & !1);
        self.next_id = self.next_id.max(ids);
        self.latest = None;
        self.logged.clear();
        Ok(())
    }
    pub fn reserve(
        &mut self,
        at: Position,
        req: Request,
        proof: ClockGuard,
        id_limit: u64,
    ) -> DbResult<Window> {
        if req.batch.is_nil()
            || req.process.is_nil()
            || req.count == 0
            || req.count > 1 << 20
            || req.ids > 1 << 20
            || at.term != req.term
            || req.term == 0
            || self.latest.is_some_and(|w| w.position.term > at.term)
        {
            return Err(DbError::WriterFenced);
        }
        if let Some(old) = self
            .logged
            .get(&req.batch)
            .copied()
            .or_else(|| self.latest.filter(|w| w.request.batch == req.batch))
        {
            return if old.request == req {
                Ok(old)
            } else {
                Err(DbError::WriteConflict("timestamp batch changed".into()))
            };
        }
        let first = start_of(req.physical_ms, req.floor, self.next)?;
        let minimum = first
            .checked_add(u64::from(req.count) * 2)
            .ok_or_else(exhausted)?;
        proof.next_commit(minimum - 2)?;
        let boundary = proof.exclusive.saturating_sub(1) & !1;
        let headroom = boundary.saturating_sub(first);
        let span = (30_000u64 << TSO_LOGICAL_BITS).min(headroom / 2);
        let end = if req.logged {
            minimum
        } else {
            first.saturating_add(span).min(boundary).max(minimum)
        };
        if end >= proof.exclusive {
            return Err(exhausted());
        }
        let first_id = self.next_id.max(1);
        let next_id = first_id.checked_add(req.ids.into()).ok_or_else(exhausted)?;
        if next_id > id_limit {
            return Err(exhausted());
        }
        let w = Window {
            request: req,
            position: at,
            start: first,
            end,
            first_id,
            proof,
        };
        self.next = end;
        self.next_id = next_id;
        self.latest = Some(w);
        if req.logged {
            self.logged.insert(req.batch, w);
        }
        Ok(w)
    }
}
#[derive(Default)]
pub struct Allocator {
    state: Option<(Window, u64)>,
}
impl Allocator {
    pub fn install(&mut self, w: Window) {
        self.state = Some((w, w.start));
    }
    pub fn invalidate(&mut self) {
        self.state = None;
    }
    pub fn take(
        &mut self,
        req: &Request,
        barrier: Position,
        current: Option<Window>,
        identity: Identity,
    ) -> DbResult<Option<Window>> {
        let Some((w, next)) = &mut self.state else {
            return Ok(None);
        };
        if Some(*w) != current
            || w.request.process != req.process
            || w.request.term != barrier.term
            || w.position.group != barrier.group
            || w.position.index > barrier.index
            || w.proof.identity != identity
            || req.term != barrier.term
            || req.logged
            || req.ids != 0
            || w.request.logged
            || req.count == 0
            || req.count > 1 << 20
        {
            return Ok(None);
        }
        let start = start_of(req.physical_ms, req.floor, *next)?;
        let end = start
            .checked_add(u64::from(req.count) * 2)
            .ok_or_else(exhausted)?;
        if end > w.end {
            return Ok(None);
        }
        w.proof.next_commit(end - 2)?;
        *next = end;
        Ok(Some(Window {
            start,
            end,
            request: *req,
            ..*w
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn windows_skip_lost_replies_overflow_and_physical_rollback() {
        let mut clock = Clock::default();
        let at = Position {
            group: Uuid::new_v4(),
            index: 3,
            term: 2,
        };
        let identity = Identity {
            cluster_uuid: Uuid::new_v4(),
            generation: 1,
        };
        let guard = ClockGuard {
            identity,
            revision: 2,
            exclusive: 9000 << 18,
        };
        let req = Request {
            batch: Uuid::new_v4(),
            process: Uuid::new_v4(),
            term: 2,
            physical_ms: 1000,
            floor: (1000 << 18) + 262142,
            count: 7,
            ids: 0,
            logged: false,
        };
        let old = clock.reserve(at, req, guard, 50).unwrap();
        assert_eq!(old.start, 1001 << 18);
        let mut volatile = Allocator::default();
        volatile.install(old);
        let first = volatile
            .take(&req, at, Some(old), identity)
            .unwrap()
            .unwrap();
        let next = volatile
            .take(
                &Request {
                    physical_ms: 1,
                    ..req
                },
                at,
                Some(old),
                identity,
            )
            .unwrap()
            .unwrap();
        assert_eq!(first.end, next.start);
        let new = Position {
            index: 8,
            term: 3,
            ..at
        };
        assert!(
            volatile
                .take(&req, new, Some(old), identity)
                .unwrap()
                .is_none()
        );
        let retry = Request {
            term: 3,
            physical_ms: 1,
            logged: true,
            batch: Uuid::new_v4(),
            ids: 4,
            ..req
        };
        let fresh = clock.reserve(new, retry, guard, 50).unwrap();
        assert!(fresh.start >= old.end);
        assert_eq!(fresh, clock.reserve(new, retry, guard, 50).unwrap());
        assert!(
            clock
                .reserve(
                    new,
                    Request {
                        batch: Uuid::new_v4(),
                        floor: u64::MAX,
                        ..retry
                    },
                    guard,
                    50
                )
                .is_err()
        );
        assert!(
            clock
                .reserve(
                    new,
                    Request {
                        batch: Uuid::new_v4(),
                        ids: 49,
                        ..retry
                    },
                    guard,
                    50
                )
                .is_err()
        );
        assert!(guard.next_commit(guard.exclusive - 2).is_err());
        let floor = guard.read_reserve(guard.exclusive - 8).unwrap();
        assert!(guard.next_commit(floor).unwrap() + 1 < guard.exclusive);
    }
}
