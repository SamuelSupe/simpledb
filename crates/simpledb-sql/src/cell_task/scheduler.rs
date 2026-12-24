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
pub(crate) struct CancelWorkers(pub Vec<tokio::task::AbortHandle>);
impl Drop for CancelWorkers {
    fn drop(&mut self) {
        for worker in &self.0 {
            worker.abort();
        }
    }
}

pub(crate) struct ReleaseBudgetOnDrop(pub Option<CellBudget>);
impl Drop for ReleaseBudgetOnDrop {
    fn drop(&mut self) {
        if let Some(wb) = self.0.take() {
            wb.release_partition();
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn plan_morsels(
    perc: &PercolatorStorage,
    tid: TenantId,
    table_id: u32,
    sk: &Bytes,
    ek: &Bytes,
    read_ts: u64,
    workers: usize,
    prof: Option<&QueryProfileCounters>,
) -> DbResult<Vec<(Bytes, Bytes)>> {
    if workers > 1 {
        let target_morsels = (workers * 8).min(64);
        let splits = perc.split_row_ranges(tid, table_id, sk, ek, target_morsels).await?;
        if splits.len() > 1 {
            perc.check_range_read_locks(tid, table_id, sk, ek, read_ts)?;
            if let Some(p) = prof {
                p.scan_parallel_workers
                    .fetch_add(workers.min(splits.len()) as u64, Ordering::Relaxed);
            }
        }
        Ok(splits)
    } else {
        Ok(vec![(sk.clone(), ek.clone())])
    }
}

pub(crate) async fn drain_morsel_workers<T, E>(
    handles: Vec<tokio::task::JoinHandle<Result<(T, CellBudget), E>>>,
    cancel: &CancelWorkers,
    panic_label: &str,
    mut on_err: impl FnMut(&mut Option<E>, E),
    mut on_panic: impl FnMut(String) -> E,
) -> Result<Vec<(T, CellBudget)>, E> {
    let mut results = Vec::with_capacity(handles.len());
    let mut failure: Option<E> = None;
    for h in handles {
        match h.await {
            Ok(Ok((val, wb))) => {
                if failure.is_some() {
                    wb.release_partition();
                } else {
                    results.push((val, wb));
                }
            }
            Ok(Err(e)) => {
                on_err(&mut failure, e);
                for ah in &cancel.0 {
                    ah.abort();
                }
            }
            Err(e) => {
                if failure.is_none() {
                    failure = Some(on_panic(format!("{panic_label}: {e}")));
                    for ah in &cancel.0 {
                        ah.abort();
                    }
                }
            }
        }
    }
    if let Some(e) = failure {
        for (_, wb) in results {
            wb.release_partition();
        }
        return Err(e);
    }
    Ok(results)
}
