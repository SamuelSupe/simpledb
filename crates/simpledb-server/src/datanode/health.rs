use super::*;
use simpledb_common::cluster::{NodeHealth, ShardHealth};

impl LogStreamHost {
    pub(super) fn shard_health(&self) -> ShardHealth {
        let rt = self.state.current_runtime();
        let store = rt.sql.storage();
        let primary = rt.primary_storage.as_ref();
        let replica = rt.replica_storage.as_ref();
        ShardHealth {
            role: rt.role.to_string(),
            visible_lsn: store.visible_lsn(),
            durable_lsn: store.durable_lsn(),
            wal_seq: primary.map_or_else(
                || replica.map_or(0, |r| r.applied_wal_seq()),
                |p| p.durable_wal_seq(),
            ),
            safe_ts: store.safe_ts(),
            ha_term: self.state.ha_term.load(Ordering::Acquire),
            writer_epoch: store.writer_epoch(),
            write_ready: primary.is_some_and(|p| p.admits_commits())
                && !self.state.is_ha_demoted()
                && !*self.state.shutdown_rx.borrow(),
            election_running: replica.is_some()
                && self.state.ha_election_running.load(Ordering::Acquire)
                && !*self.state.shutdown_rx.borrow(),
        }
    }
}

#[derive(Default)]
pub(super) struct CpuUsage(parking_lot::Mutex<Option<(Instant, u64, Option<u64>)>>);

impl CpuUsage {
    // Measure a cgroup-wide delta, not process lifetime CPU or load average.
    // A cold or missing sample never admits additional planned work.
    fn sample(&self) -> Option<u64> {
        let mut last = self.0.lock();
        if let Some((t, _, value)) = *last
            && t.elapsed() < Duration::from_millis(500)
        {
            return value;
        }
        let (us, cpus) = simpledb_common::cgroup::cpu_usage()?;
        let now = Instant::now();
        let pct = last.and_then(|(at, prev, _)| {
            let elapsed = now.duration_since(at).as_secs_f64();
            Some((us.checked_sub(prev)? as f64 / (elapsed * 10_000.0 * cpus)) as u64)
        });
        *last = Some((now, us, pct));
        pct
    }
}

impl DataNodeState {
    fn health(&self) -> NodeHealth {
        let shards = self
            .shards
            .iter()
            .map(|e| (e.key().clone(), e.shard_health()))
            .collect();
        let registered = self
            .session
            .as_ref()
            .is_some_and(|s| s.lease_id().is_some());
        let mut blockers = Vec::new();
        let cpu_percent = self.session.as_ref().and_then(|_| self.cpu.sample());
        if self.managed_cluster.is_some() {
            let mem = self.mem_arbiter.snapshot();
            if !registered {
                blockers.push("session".into());
            }
            if !self.failed_mounts.is_empty() {
                blockers.push("mount".into());
            }
            if cpu_percent.is_none_or(|p| p >= 85) {
                blockers.push("cpu".into());
            }
            if mem
                .memtable_in_use_bytes
                .saturating_add(mem.replica_memtable_in_use_bytes)
                >= mem.memtable_budget_bytes / 5 * 4
                || mem.sql_qos_in_use_bytes >= mem.sql_qos_budget_bytes / 5 * 4
            {
                blockers.push("memory".into());
            }
            // Cache is evictable. Reserve at least one working set per LS
            // (including the prospective extra member), not unused L2 bytes.
            if mem.block_cache_budget_bytes / (self.shards.len() as u64 + 1) < 8 << 20 {
                blockers.push("cache".into());
            }
        }
        NodeHealth {
            ok: true,
            node_id: self.node_id.clone(),
            boot_id: self
                .session
                .as_ref()
                .map(|s| s.boot_id.clone())
                .unwrap_or_default(),
            registered,
            capacity_available: blockers.is_empty(),
            admission_blockers: blockers,
            cpu_percent,
            shards,
        }
    }
}

pub(super) async fn handle_dn_health(State(dn): State<Arc<DataNodeState>>) -> Response {
    axum::Json(dn.health()).into_response()
}

impl DataNodeState {
    pub fn is_ready(&self) -> bool {
        let health = self.health();
        self.failed_mounts.is_empty()
            && (self.managed_cluster.is_none()
                || (health.registered
                    && self.permanent.iter().all(|ls| {
                        health
                            .shards
                            .get(ls)
                            .is_some_and(|s| s.write_ready || s.election_running)
                    })))
    }
}

pub(super) async fn handle_dn_ready(State(dn): State<Arc<DataNodeState>>) -> Response {
    let ready = dn.is_ready();
    let code = if ready {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };
    (code, axum::Json(json!({"ready": ready}))).into_response()
}

/// A healthy HTTP endpoint at a reused origin is insufficient proof of identity.
pub async fn probe_managed_node(
    client: &reqwest::Client,
    reg: &simpledb_common::cluster::ManagedNodeRegistration,
) -> Option<NodeHealth> {
    let h = client
        .get(format!(
            "{}/v1/datanode/health",
            reg.origin.trim_end_matches('/')
        ))
        .timeout(Duration::from_millis(500))
        .send()
        .await
        .ok()?
        .error_for_status()
        .ok()?
        .json::<NodeHealth>()
        .await
        .ok()?;
    (h.ok
        && h.registered
        && h.node_id == reg.node_id
        && h.boot_id == reg.boot_id
        && !reg.maintenance)
        .then_some(h)
}
