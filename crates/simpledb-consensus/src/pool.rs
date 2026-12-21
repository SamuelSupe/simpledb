use crate::{Journal, Outbound, Peer, Replica, Settings, StateMachine, fault, transport::Network};
use simpledb_common::{DbResult, native::META};
use std::{path::Path, sync::Arc};
use tokio::{
    runtime::{Builder, Runtime},
    sync::mpsc,
};

/// One independent Tokio and blocking pool per lane, with a separate engine and RPC budget.
pub struct Pool {
    runtime: Option<Runtime>,
    meta: bool,
    journal: Journal,
    outbound: mpsc::Sender<Outbound>,
}

impl Pool {
    pub fn open(dir: &Path, net: &Network, meta: bool, workers: usize) -> DbResult<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(workers.max(1))
            .max_blocking_threads(workers.max(2) * 2)
            .thread_name(if meta { "meta-raft" } else { "data-raft" })
            .enable_all()
            .build()
            .map_err(fault)?;
        let journal = match Journal::open_with_prefill(dir, !meta) {
            Ok(j) => j,
            Err(e) => {
                runtime.shutdown_background();
                return Err(e);
            }
        };
        let outbound = {
            let _guard = runtime.enter();
            net.dispatcher(1024)
        };
        Ok(Self {
            runtime: Some(runtime),
            meta,
            journal,
            outbound,
        })
    }
    pub fn journal(&self) -> &Journal {
        &self.journal
    }
    pub async fn start(
        &self,
        spec: Replica,
        create: bool,
        machine: Arc<dyn StateMachine>,
        settings: Settings,
    ) -> DbResult<Peer> {
        if self.meta != (spec.group.id == META) {
            return Err(fault("wrong raft lane"));
        }
        self.runtime
            .as_ref()
            .unwrap()
            .spawn(Peer::start(
                self.journal.clone(),
                spec,
                create,
                machine,
                self.outbound.clone(),
                settings,
            ))
            .await
            .map_err(fault)?
    }
}
impl Drop for Pool {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}
