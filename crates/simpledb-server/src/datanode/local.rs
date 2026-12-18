//! A read-only capability tied to an observed registration and a specific LS
//! mount. No storage handle or general-purpose RPC executor leaves this crate.
use super::{DataNodeState, LogStreamHost};
use crate::internal_dist::{
    DistRpcWire, MAX_DIST_RPC_BYTES, bincode_decode_rpc, dispatch_read_wire, verify_internal_token,
    wire::{DistReadOp, DistRpcReq, DistRpcResp},
};
use crate::{busy_err, int_err, server::NodeRuntime};
use simpledb_common::{
    DbError, DbResult, GlobalMemoryBudget, NodeRole,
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
                | DistReadOp::JoinPage(..)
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
        self.url == url && self.replica == replica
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

    /// The JoinSet aborts the producer on timeout or dropped consumer. Never
    /// detach a storage read just because a frontend stopped polling.
    pub async fn read(
        self,
        req: DistRpcReq,
        token: Option<String>,
        still_selected: impl FnOnce() -> bool + Send + 'static,
    ) -> DbResult<DistRpcResp> {
        if !supported_read(&req) {
            return Err(DbError::Unsupported("not a local read".into()));
        }
        let node = self.node.upgrade().ok_or_else(stale)?;
        let handle = node.fg_runtime.clone();
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn_on(
            async move {
                let host = self.host.upgrade().ok_or_else(stale)?;
                let _guard = host.local_reads.try_read().map_err(|_| stale())?;
                let rt = self.runtime.upgrade().ok_or_else(stale)?;
                verify_internal_token(&host.state, token.as_deref())?;
                let input = Charge::new(&node.mem_arbiter, checked_size(&req)?)?;
                if Instant::now() >= self.expires
                    || !still_selected()
                    || !self.current(&node, &host, &rt)
                {
                    return Err(stale());
                }
                let out = dispatch_read_wire(&host.state, rt.clone(), req).await?;
                drop(input);
                // The validity deadline bounds admission, not an already admitted
                // scan. A role/lease change during execution still discards its result.
                if !self.current(&node, &host, &rt) {
                    return Err(stale());
                }
                let result = match out {
                    DistRpcWire::Resp(r) => r,
                    DistRpcWire::PreEncodedOk(bytes) => {
                        bincode_decode_rpc::<DbResult<DistRpcResp>>(&bytes)??
                    }
                };
                let bytes = checked_size(&Ok::<_, DbError>(&result))?;
                Ok::<_, DbError>((result, Charge::new(&node.mem_arbiter, bytes)?))
            },
            &handle,
        );
        let (result, _in_transit) = tasks
            .join_next()
            .await
            .expect("one local read")
            .map_err(int_err)??;
        Ok(result)
    }
}

fn stale() -> DbError {
    busy_err("local read target changed")
}

fn checked_size<T: serde::Serialize>(value: &T) -> DbResult<u64> {
    let bytes = bincode::serialized_size(value).map_err(int_err)?;
    if bytes > MAX_DIST_RPC_BYTES {
        return Err(DbError::QueryLimitExceeded(format!(
            "local RPC exceeds {MAX_DIST_RPC_BYTES} bytes"
        )));
    }
    Ok(bytes)
}

struct Charge(Arc<GlobalMemoryBudget>, u64);

impl Charge {
    fn new(budget: &Arc<GlobalMemoryBudget>, bytes: u64) -> DbResult<Self> {
        if !budget.try_reserve_sql(bytes) {
            return Err(DbError::QueryLimitExceeded(
                "node SQL budget exhausted by local RPC".into(),
            ));
        }
        Ok(Self(budget.clone(), bytes))
    }
}

impl Drop for Charge {
    fn drop(&mut self) {
        self.0.release_sql(self.1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn retain_the_wire_size_limit_without_allocating_a_frame() {
        let limit = MAX_DIST_RPC_BYTES as usize;
        let value = Bytes::from(vec![0; limit - 8]);
        assert_eq!(checked_size(&value).unwrap(), MAX_DIST_RPC_BYTES);
        assert!(matches!(
            checked_size(&(value, 1u8)),
            Err(DbError::QueryLimitExceeded(_))
        ));
    }

    #[tokio::test]
    async fn cancellation_returns_the_in_transit_budget() {
        let budget = GlobalMemoryBudget::new(Some(64 << 20));
        let capacity = budget.sql_qos_budget_bytes();
        let b = budget.clone();
        let (started, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let _pending = Charge::new(&b, capacity).unwrap();
            started.send(()).unwrap();
            std::future::pending::<()>().await
        });
        ready.await.unwrap();
        assert!(Charge::new(&budget, 1).is_err());
        task.abort();
        let _ = task.await;
        assert_eq!(budget.sql_qos_in_use_bytes(), 0);
    }
}
