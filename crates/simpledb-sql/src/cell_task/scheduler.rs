//! Bound analytical scans within this process. No point request, commit,
//! lease renewal or lock resolution acquires a slot here.
use super::*;
use std::sync::OnceLock;
use tokio::sync::{Semaphore, SemaphorePermit};

fn slots() -> &'static Semaphore {
    static SLOTS: OnceLock<Semaphore> = OnceLock::new();
    SLOTS.get_or_init(|| {
        let cpus = std::thread::available_parallelism().map_or(2, |n| n.get());
        Semaphore::new(cpus.saturating_sub(1).max(1))
    })
}

pub(super) async fn admit(
    access: &CellAccess,
    budget: &CellBudget,
) -> DbResult<Option<SemaphorePermit<'static>>> {
    if !crate::qos::batch_pipeline_enabled() || !matches!(access, CellAccess::Full) {
        return Ok(None);
    }
    budget.check_deadline()?;
    if let Ok(slot) = slots().try_acquire() {
        return Ok(Some(slot));
    }
    let start = std::time::Instant::now();
    let slot = tokio::time::timeout_at(budget.deadline().into(), slots().acquire())
        .await
        .map_err(|_| DbError::QueryLimitExceeded("cell scan admission timed out".into()))?
        .expect("private scan semaphore never closes");
    tracing::debug!(
        wait_us = start.elapsed().as_micros() as u64,
        "queued cell scan"
    );
    Ok(Some(slot))
}

// Never wait for another slot while holding the first one.
pub(super) fn probe_workers() -> (usize, Option<SemaphorePermit<'static>>) {
    if !crate::qos::batch_pipeline_enabled() {
        return (
            std::thread::available_parallelism()
                .map_or(2, |n| n.get())
                .clamp(2, 4),
            None,
        );
    }
    for count in (1..=3).rev() {
        if let Ok(extra) = slots().try_acquire_many(count) {
            return (1 + count as usize, Some(extra));
        }
    }
    (1, None)
}

#[derive(Default)]
pub(super) struct CancelWorkers(pub Vec<tokio::task::AbortHandle>);
impl Drop for CancelWorkers {
    fn drop(&mut self) {
        for worker in &self.0 {
            worker.abort();
        }
    }
}
