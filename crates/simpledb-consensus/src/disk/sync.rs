//! Group commit within a single durability lane. Drivers submit at most
//! one Ready each and wait for the synchronous write before advancing Raft.
use super::*;
use std::{
    collections::VecDeque,
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
};
use tokio::sync::oneshot;

#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct SyncStats {
    pub requests: u64,
    pub flushes: u64,
    pub merged_flushes: u64,
    pub peak_batch: u64,
    pub bytes: u64,
    pub wait_us: u64,
    pub sync_us: u64,
    pub failures: u64,
}

struct Write {
    batch: LogBatch,
    queued: Instant,
    done: oneshot::Sender<DbResult<()>>,
    trace: Option<(u64, u64)>,
}
#[derive(Default)]
struct State {
    queue: VecDeque<Write>,
    draining: bool,
    counters: SyncStats,
}
#[derive(Default)]
pub(super) struct Lane {
    state: Mutex<State>,
    separate: AtomicBool,
    append: Mutex<()>,
    failure: std::sync::OnceLock<DbError>,
    #[cfg(test)]
    panic_sync: AtomicBool,
}

impl Journal {
    #[cfg(test)]
    pub(crate) fn pause_flush(&self) {
        let mut state = self.2.state.lock();
        assert!(!state.draining && state.queue.is_empty());
        state.draining = true;
    }
    #[cfg(test)]
    pub(crate) fn resume_flush(&self) {
        self.drain();
    }
    pub(crate) fn healthy(&self) -> DbResult<()> {
        match self.2.failure.get() {
            Some(e) => Err(e.clone()),
            None => Ok(()),
        }
    }

    // raft-engine 0.4 aborts a sync by unwinding its write group. Discard
    // the entire lane until it is reopened. Never retry on this engine or
    // leave a queued driver waiting for a worker that has unwound.
    pub(super) fn protected_io<T>(&self, io: impl FnOnce() -> DbResult<T>) -> DbResult<T> {
        self.healthy()?;
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(io))
            .unwrap_or_else(|_| Err(fault("journal I/O panicked, restart required")))
        {
            Ok(value) => {
                self.healthy()?;
                Ok(value)
            }
            Err(e) => Err(self.2.failure.get_or_init(|| e).clone()),
        }
    }

    // Initialization and learner provisioning write synchronously too.
    // They must not enter the engine's internal write barrier behind a
    // failing worker and consume a result for an unsynced append.
    fn append(&self, build: impl FnOnce() -> DbResult<LogBatch>) -> DbResult<()> {
        let _one = self.2.append.lock();
        self.protected_io(|| {
            let mut batch = build()?;
            #[cfg(test)]
            {
                if self.3.load(Ordering::Relaxed) {
                    return Err(fault("injected sync failure"));
                }
                assert!(
                    !self.2.panic_sync.load(Ordering::Relaxed),
                    "injected sync panic"
                );
            }
            if !batch.is_empty() {
                self.0.write(&mut batch, true).map_err(fault)?;
            }
            Ok(())
        })
    }

    pub(super) fn write(&self, batch: LogBatch) -> DbResult<()> {
        self.append(|| Ok(batch))
    }

    pub fn merge_writes(&self, enable: bool) {
        self.2.separate.store(!enable, Ordering::Relaxed);
    }
    pub fn sync_stats(&self) -> SyncStats {
        self.2.state.lock().counters
    }
    pub(crate) async fn sync(&self, batch: LogBatch) -> DbResult<()> {
        self.sync_ready(batch, None).await
    }
    pub(crate) async fn sync_ready(
        &self,
        batch: LogBatch,
        trace: Option<(u64, u64)>,
    ) -> DbResult<()> {
        if batch.is_empty() {
            return self.healthy();
        }
        let (done, rx) = oneshot::channel();
        let start = {
            let mut s = self.2.state.lock();
            self.healthy()?;
            s.queue.push_back(Write {
                batch,
                queued: Instant::now(),
                done,
                trace,
            });
            !std::mem::replace(&mut s.draining, true)
        };
        if start {
            let j = self.clone();
            tokio::task::spawn_blocking(move || j.drain());
        }
        rx.await.map_err(fault)?
    }
    fn drain(&self) {
        loop {
            let mut work = {
                let mut s = self.2.state.lock();
                let Some(first) = s.queue.pop_front() else {
                    s.draining = false;
                    return;
                };
                let mut bytes = first.batch.approximate_size();
                let mut v = vec![first];
                if !self.2.separate.load(Ordering::Relaxed) {
                    while v.len() < 32
                        && s.queue.front().is_some_and(|w| {
                            bytes.saturating_add(w.batch.approximate_size()) <= 8 << 20
                        })
                    {
                        let next = s.queue.pop_front().unwrap();
                        bytes += next.batch.approximate_size();
                        v.push(next);
                    }
                }
                s.counters.bytes += bytes as u64;
                v
            };
            let start = Instant::now();
            let result = self.append(|| {
                let mut batch = std::mem::take(&mut work[0].batch);
                for w in &mut work[1..] {
                    batch.merge(&mut w.batch).map_err(fault)?;
                }
                Ok(batch)
            });
            let n = work.len() as u64;
            {
                let mut s = self.2.state.lock();
                let c = &mut s.counters;
                c.requests += n;
                c.flushes += 1;
                c.merged_flushes += u64::from(n > 1);
                c.peak_batch = c.peak_batch.max(n);
                c.wait_us += work
                    .iter()
                    .map(|w| start.duration_since(w.queued).as_micros() as u64)
                    .sum::<u64>();
                c.sync_us += start.elapsed().as_micros() as u64;
                if result.is_err() {
                    c.failures += 1;
                    work.extend(s.queue.drain(..));
                    s.draining = false;
                }
            }
            let flush = work
                .iter()
                .any(|w| w.trace.is_some())
                .then(|| self.2.state.lock().counters.flushes);
            for w in work {
                if let (Some((group, ready)), Some(flush)) = (w.trace, flush) {
                    tracing::debug!(target:"simpledb::native_perf",group,ready,flush,merged=n,queue_us=start.duration_since(w.queued).as_micros() as u64, service_us=start.elapsed().as_micros() as u64,ok=result.is_ok(),"journal");
                }
                let _ = w.done.send(result.clone());
            }
            if result.is_err() {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn sync_panic_rejects_current_queued_and_future_appends_only_on_that_lane() {
        let root = tempfile::tempdir().unwrap();
        let journal = Journal::open(&root.path().join("data")).unwrap();
        let meta = Journal::open(&root.path().join("meta")).unwrap();
        let batch = |group| {
            let mut b = LogBatch::default();
            b.put(group, b"evidence".to_vec(), vec![1]).unwrap();
            b
        };

        // A failure in the first batch must also complete the two batches
        // waiting behind it. Clearing the OS fault must not revive this lane.
        journal.merge_writes(false);
        journal.pause_flush();
        let mut pending = Vec::new();
        for id in 2..=4 {
            let j = journal.clone();
            let b = batch(id);
            pending.push(tokio::spawn(async move { j.sync(b).await }));
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while journal.2.state.lock().queue.len() != 3 {
                tokio::task::yield_now().await;
            }
            journal.2.panic_sync.store(true, Ordering::Relaxed);
            journal.resume_flush();
            journal.2.panic_sync.store(false, Ordering::Relaxed);
            for waiter in pending {
                assert!(waiter.await.unwrap().is_err());
            }
            assert!(journal.sync(batch(5)).await.is_err());
            assert!(journal.write(batch(6)).is_err());
            meta.sync(batch(1)).await.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(journal.sync_stats().failures, 1);
        assert_eq!(meta.0.get(1, b"evidence"), Some(vec![1]));
        assert!(journal.groups().is_empty());
    }

    #[tokio::test]
    async fn merged_ready_is_all_durable_or_all_failed() {
        for fail in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let j = Journal::open(dir.path()).unwrap();
            if fail {
                j.fail_writes();
            }
            // Hold the drain so the three requests are in a known cohort.
            j.pause_flush();
            let mut pending = Vec::new();
            for id in 2..=4 {
                let mut b = LogBatch::default();
                b.put(id, b"test".to_vec(), vec![id as u8]).unwrap();
                let journal = j.clone();
                pending.push(tokio::spawn(async move { journal.sync(b).await }));
            }
            while j.2.state.lock().queue.len() < 3 {
                tokio::task::yield_now().await
            }
            j.resume_flush();
            for job in pending {
                assert_eq!(job.await.unwrap().is_err(), fail);
            }
            let counters = j.sync_stats();
            assert_eq!(
                (counters.requests, counters.flushes, counters.peak_batch),
                (3, 1, 3)
            );
            if fail {
                let mut b = LogBatch::default();
                b.put(4, b"test".to_vec(), vec![4]).unwrap();
                assert!(j.sync(b).await.is_err());
            }
            drop(j);
            // Concurrent subprocess tests may briefly retain the flock between fork and exec.
            let until = Instant::now() + std::time::Duration::from_secs(2);
            let rebuilt = loop {
                match Journal::open(dir.path()) {
                    Err(e)
                        if e.to_string().contains("Failed to lock file")
                            && Instant::now() < until =>
                    {
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await
                    }
                    result => break result.unwrap(),
                }
            };
            for id in 2..=4 {
                assert_eq!(
                    rebuilt.0.get(id, b"test"),
                    (!fail).then_some(vec![id as u8])
                );
            }
        }
    }
}
