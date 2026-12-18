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
}
#[derive(Default)]
struct State {
    queue: VecDeque<Write>,
    draining: bool,
    counters: SyncStats,
    failed: Option<DbError>,
}
#[derive(Default)]
pub(super) struct Lane {
    state: Mutex<State>,
    separate: AtomicBool,
}

impl Journal {
    pub fn merge_writes(&self, enable: bool) {
        self.2.separate.store(!enable, Ordering::Relaxed);
    }
    pub fn sync_stats(&self) -> SyncStats {
        self.2.state.lock().counters
    }
    pub(crate) async fn sync(&self, batch: LogBatch) -> DbResult<()> {
        if batch.is_empty() {
            return Ok(());
        }
        let (done, rx) = oneshot::channel();
        let start = {
            let mut s = self.2.state.lock();
            if let Some(e) = &s.failed {
                return Err(e.clone());
            }
            s.queue.push_back(Write {
                batch,
                queued: Instant::now(),
                done,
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
            let result = (|| {
                let mut batch = std::mem::take(&mut work[0].batch);
                for w in &mut work[1..] {
                    batch.merge(&mut w.batch).map_err(fault)?;
                }
                self.write(batch)
            })();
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
                if let Err(e) = &result {
                    c.failures += 1;
                    s.failed = Some(e.clone());
                    work.extend(s.queue.drain(..));
                    s.draining = false;
                }
            }
            for w in work {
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
    async fn merged_ready_is_all_durable_or_all_failed() {
        for fail in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let j = Journal::open(dir.path()).unwrap();
            if fail {
                j.fail_writes();
            }
            // Hold the drain so the three requests are in a known cohort.
            j.2.state.lock().draining = true;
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
            j.drain();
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
