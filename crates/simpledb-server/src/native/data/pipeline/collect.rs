//! Receive a bounded prefix while the preceding batch replicates. Do not
//! inspect the live cursor or assign commit times before ordering it.
use super::*;
use std::collections::VecDeque;

pub(super) struct Collector {
    pub(super) rx: mpsc::Receiver<Work>,
    pub(super) buffer: VecDeque<Work>,
}
impl Collector {
    pub(super) fn new(rx: mpsc::Receiver<Work>) -> Self {
        Self {
            rx,
            buffer: VecDeque::new(),
        }
    }
    pub(super) fn try_next(&mut self) -> Option<Work> {
        self.buffer.pop_front().or_else(|| self.rx.try_recv().ok())
    }
    pub(super) async fn first(&mut self) -> Option<Work> {
        match self.buffer.pop_front() {
            Some(w) => Some(w),
            None => self.rx.recv().await,
        }
    }
    pub(super) async fn collect_until<F: std::future::Future>(
        &mut self,
        finish: F,
        width: usize,
        enabled: bool,
        slot: &Slot,
    ) -> F::Output {
        if !enabled || width == 1 || !self.buffer.is_empty() {
            return finish.await;
        }
        tokio::pin!(finish);
        let mut keys = BTreeSet::new();
        let mut ids = BTreeSet::new();
        while self.buffer.len() < width {
            let next = tokio::select! {
                biased;
                result=&mut finish=>return result,
                w=self.rx.recv()=>w,
            };
            let Some(w) = next else { break };
            let stop = !matches!(&w.step,Step::Start{writes,plan,..} if plan.protocol==Protocol::One &&
              ids.insert(plan.id) && writes.iter().all(|op|keys.insert(op.key().clone())))
                || self
                    .buffer
                    .front()
                    .is_some_and(|head| head.term != w.term || head.guarded != w.guarded);
            let size = w._permit.num_permits() as u64;
            self.buffer.push_back(w);
            if stop {
                break;
            }
            let mut m = slot.pipeline.metrics.lock();
            m.prepared += 1;
            m.prepared_bytes += size;
        }
        finish.await
    }
}
