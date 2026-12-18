//! Optional process-local resources. A split Router never receives this handle.
use simpledb_common::{DbResult, GlobalMemoryBudget};
use simpledb_server::datanode::DataNodeState;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use std::sync::{
    Arc, Weak,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::{Semaphore, SemaphorePermit};

pub struct LocalAccess {
    pub(crate) node: Weak<DataNodeState>,
    pub(crate) budget: Arc<GlobalMemoryBudget>,
    draining: AtomicBool,
    requests: Semaphore,
    capacity: usize,
    pub(crate) read: AtomicBool,
    candidates: std::sync::atomic::AtomicU64,
    rejected: std::sync::atomic::AtomicU64,
    slots: Semaphore,
    max_slots: usize,
}

impl LocalAccess {
    pub fn new(node: &Arc<DataNodeState>) -> Arc<Self> {
        let capacity =
            (std::thread::available_parallelism().map_or(1, |n| n.get()) * 32).clamp(64, 1024);
        Arc::new(Self {
            node: Arc::downgrade(node),
            budget: node.mem_arbiter.clone(),
            draining: AtomicBool::new(false),
            requests: Semaphore::new(capacity),
            capacity,
            read: AtomicBool::new(false),
            candidates: Default::default(),
            rejected: Default::default(),
            slots: Semaphore::new(capacity),
            max_slots: capacity,
        })
    }

    pub fn set_read(&self, enabled: bool) {
        self.read.store(enabled, Ordering::Release);
    }

    pub fn begin_drain(&self) {
        self.draining.store(true, Ordering::Release);
    }

    pub fn idle(&self) -> bool {
        self.requests.available_permits() == self.capacity
    }

    pub(crate) fn admit(&self) -> Option<SemaphorePermit<'_>> {
        self.requests.try_acquire().ok()
    }

    pub(crate) fn draining(&self) -> bool {
        self.draining.load(Ordering::Acquire)
    }

    pub(crate) fn node_ready(&self) -> bool {
        self.node.upgrade().is_some_and(|n| n.is_ready())
    }
}

impl LocalAccess {
    pub(crate) fn render(&self, out: &mut String) {
        use std::fmt::Write;
        let _ = writeln!(
            out,
            "simpledb_local_ops_enabled{{op=\"read\"}} {}",
            u8::from(self.read.load(Ordering::Acquire))
        );
        let _ = writeln!(
            out,
            "simpledb_local_candidate_total{{op=\"read\"}} {}",
            self.candidates.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "simpledb_local_rejected_total{{op=\"read\"}} {}",
            self.rejected.load(Ordering::Relaxed)
        );
        let _ = writeln!(
            out,
            "simpledb_local_inflight{{op=\"read\"}} {}",
            self.max_slots - self.slots.available_permits()
        );
    }
}

impl crate::DistributedRuntime {
    pub(crate) async fn read_target(
        &self,
        cid: &str,
        target: &Arc<crate::NodeTarget>,
        replica: bool,
        req: DistRpcReq,
        _deadline: tokio::time::Instant,
    ) -> DbResult<DistRpcResp> {
        let Some(local) = self.directory.fused.get() else {
            return self.rpc_url(&target.url, &req).await;
        };
        if simpledb_server::datanode::local::supported_read(&req) {
            let cell = self.cell_pool(cid)?;
            let proof = cell.local_route(target, replica);
            if matches!(proof, Ok(Some(_))) {
                local.candidates.fetch_add(1, Ordering::Relaxed);
            }
            if proof.is_err() {
                local.rejected.fetch_add(1, Ordering::Relaxed);
            }
        }
        self.rpc_url(&target.url, &req).await
    }
}
