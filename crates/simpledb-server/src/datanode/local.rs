//! A read-only capability tied to an observed registration and a specific LS
//! mount. No storage handle or general-purpose RPC executor leaves this crate.
use super::{DataNodeState, LogStreamHost};
use crate::internal_dist::wire::{DistReadOp, DistRpcReq};
use crate::server::NodeRuntime;
use simpledb_common::{
    NodeRole,
    cluster::{ManagedNodeRegistration, ShardHealth, derive_ls_url},
};
use std::{
    sync::{Arc, Weak},
    time::Instant,
};

#[derive(Clone)]
pub struct LocalTarget {
    node: Weak<DataNodeState>,
    host: Weak<LogStreamHost>,
    runtime: Weak<NodeRuntime>,
    url: String,
    lease: i64,
    generation: u64,
    observed: Instant,
    expires: Instant,
    term: u64,
    epoch: u64,
    replica: bool,
}

pub fn supported_read(req: &DistRpcReq) -> bool {
    matches!(
        req,
        DistRpcReq::PartialRead(
            ..,
            DistReadOp::Select(..)
                | DistReadOp::SelectKeys(..)
                | DistReadOp::PartialAgg(..)
                | DistReadOp::CellTask(..)
        )
    )
}

impl LocalTarget {
    /// Called only for a verified primary or an eligible, observed replica.
    pub fn observe(
        node: &Arc<DataNodeState>,
        registration: &ManagedNodeRegistration,
        ls: &str,
        health: &ShardHealth,
        observed: Instant,
        expires: Instant,
    ) -> Option<Self> {
        let session = node.session.as_ref()?;
        if registration.maintenance
            || registration.node_id != node.node_id
            || registration.boot_id != session.boot_id
            || registration.node_id != session.node_id
        {
            return None;
        }
        let lease = session.observed_lease(observed, registration.spec_generation)?;
        let host = node.resolve_ls(Some(ls))?;
        let rt = host.state.current_runtime();
        let target = Self {
            node: Arc::downgrade(node),
            host: Arc::downgrade(&host),
            runtime: Arc::downgrade(&rt),
            url: derive_ls_url(&registration.origin, ls),
            lease,
            generation: registration.spec_generation,
            observed,
            expires,
            term: health.ha_term,
            epoch: health.writer_epoch,
            replica: health.role == "replica",
        };
        (host.mounted_at <= observed && target.current(node, &host, &rt)).then_some(target)
    }

    pub fn matches(&self, url: &str, replica: bool) -> bool {
        Instant::now() < self.expires
            && self.url == url
            && self.replica == replica
            && self.node.strong_count() > 0
            && self.host.strong_count() > 0
            && self.runtime.strong_count() > 0
    }

    fn current(
        &self,
        node: &DataNodeState,
        host: &Arc<LogStreamHost>,
        rt: &Arc<NodeRuntime>,
    ) -> bool {
        if node
            .session
            .as_ref()
            .and_then(|s| s.observed_lease(self.observed, self.generation))
            != Some(self.lease)
            || !node
                .resolve_ls(Some(&host.ls_id))
                .is_some_and(|h| Arc::ptr_eq(&h, host))
            || !Arc::ptr_eq(&host.state.current_runtime(), rt)
        {
            return false;
        }
        let state = host.shard_health();
        if self.replica {
            rt.role == NodeRole::Replica
                && state.role == "replica"
                && state.election_running
                && state.ha_term == self.term
                && state.writer_epoch == self.epoch
        } else {
            rt.role == NodeRole::Primary
                && state.writable(self.term, self.epoch)
                && !host.state.is_primary_fenced(rt)
        }
    }
}
