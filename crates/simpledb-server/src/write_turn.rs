//! Transient scheduling for point writes competing across Routers. The queue
//! never owns MVCC locks or decisions. Losing a turn just restores optimistic
//! concurrency, including on a Cell restart.
use std::sync::OnceLock;
use tokio::sync::{Mutex, Notify};
use tokio::time::{Duration, Instant, timeout, timeout_at};

#[derive(Default)]
pub(crate) struct WriteTurns(OnceLock<Box<[Slot]>>);

#[derive(Default)]
struct Slot {
    line: Mutex<()>,
    owner: parking_lot::Mutex<Option<(u128, Instant)>>,
    released: Notify,
}

impl WriteTurns {
    fn slot(&self, key: u64) -> &Slot {
        // Fixed memory even for abandoned or never-repeated keys. A collision
        // can only serialize two otherwise independent batches.
        let slots = self
            .0
            .get_or_init(|| (0..8192).map(|_| Slot::default()).collect());
        &slots[key as usize % slots.len()]
    }

    /// A grant reports whether another writer was ahead of us. None means
    /// the caller should proceed optimistically without a turn.
    pub(crate) async fn acquire(&self, key: u64, id: u128) -> Option<bool> {
        let slot = self.slot(key);
        // Bypass scheduling if the head stalls. Expiry recovers abandoned
        // turns without a background timer or a dependency on Router liveness.
        timeout(Duration::from_millis(750), async {
            let (mut waited, _head) = match slot.line.try_lock() {
                Ok(head) => (false, head),
                Err(_) => (true, slot.line.lock().await),
            };
            loop {
                let until = {
                    let mut current = slot.owner.lock();
                    let now = Instant::now();
                    match *current {
                        Some((_, until)) if until > now => until,
                        _ => {
                            *current = Some((id, now + Duration::from_millis(500)));
                            return waited;
                        }
                    }
                };
                waited = true;
                let _ = timeout_at(until, slot.released.notified()).await;
            }
        })
        .await
        .ok()
    }

    pub(crate) fn release(&self, key: u64, id: u128) {
        let slot = self.slot(key);
        let mut owner = slot.owner.lock();
        if owner.is_some_and(|(held, _)| held == id) {
            *owner = None;
            slot.released.notify_one();
        }
    }
}

#[tokio::test]
async fn expired_write_turn_cannot_release_its_successor() {
    let turns = WriteTurns::default();
    assert_eq!(turns.acquire(5, 1).await, Some(false));
    turns.slot(5).owner.lock().as_mut().unwrap().1 = Instant::now();
    assert_eq!(turns.acquire(5, 2).await, Some(false));
    turns.release(5, 1);
    let mut next = Box::pin(turns.acquire(5, 3));
    assert!(futures::poll!(next.as_mut()).is_pending());
    drop(next);
    let mut last = Box::pin(turns.acquire(5, 4));
    assert!(futures::poll!(last.as_mut()).is_pending());
    turns.release(5, 2);
    assert_eq!(last.await, Some(true));
}
