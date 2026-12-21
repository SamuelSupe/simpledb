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
        let mut fast_update_keys = BTreeSet::new();
        let mut ids = BTreeSet::new();
        while self.buffer.len() < width {
            let next = tokio::select! {
                biased;
                result=&mut finish=>return result,
                w=self.rx.recv()=>w,
            };
            let Some(w) = next else { break };
            let compatible = if let Some(op) = &w.fast_op {
                let rck = op.receipt_key();
                let id_ok = ids.insert(w.fast_id);
                let rck_ok = rck.is_empty()
                    || (!fast_update_keys.contains(rck) && keys.insert(rck.clone()));
                let row_ok = if op.is_atomic_update() {
                    let rk = op.single_row_key().expect("atomic update row key");
                    !keys.contains(rk) && {
                        fast_update_keys.insert(rk.clone());
                        true
                    }
                } else {
                    let mut ok = true;
                    op.for_each_row_key(|rk| {
                        if fast_update_keys.contains(rk) || !keys.insert(rk.clone()) {
                            ok = false;
                        }
                    });
                    ok
                };
                id_ok && rck_ok && row_ok
            } else if w.raw_action.is_some() {
                false
            } else {
                matches!(&w.step, Step::Start { writes, plan, .. } if plan.protocol == Protocol::One
                    && ids.insert(plan.id)
                    && writes.iter().all(|op| !fast_update_keys.contains(op.key()) && keys.insert(op.key().clone())))
            };
            let stop = !compatible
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
