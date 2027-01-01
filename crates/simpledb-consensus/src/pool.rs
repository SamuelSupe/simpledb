use crate::{
    Journal, Outbound, Peer, Replica, Settings, StateMachine, SyncStats, fault, transport::Network,
};
use simpledb_common::{DbResult, native::META};
use std::{path::Path, sync::Arc};
use tokio::{
    runtime::{Builder, Runtime},
    sync::mpsc,
};

// Default to 1 shared group-commit Data WAL lane (optimal for single-disk / virtualized
// NVMe where concurrent fdatasync streams serialize on the host disk); set
// `SIMPLEDB_RAFT_WAL_LANES=2..8` on multi-NVMe deployments for parallel fdatasync lanes.
const DEFAULT_DATA_WAL_LANES: usize = 1;
const MAX_DATA_WAL_LANES: usize = 8;

/// Resolve lane directories for a Raft WAL pool while preserving 100% backward compatibility
/// with existing single-directory (`data/*.raftlog`) volumes and existing multi-lane volumes.
fn resolve_lane_dirs(dir: &Path, meta: bool, requested_lanes: usize) -> DbResult<Vec<std::path::PathBuf>> {
    if meta {
        return Ok(vec![dir.to_path_buf()]);
    }
    if dir.join("lane-0").is_dir() {
        let mut dirs = Vec::new();
        for idx in 0..MAX_DATA_WAL_LANES {
            let sub = dir.join(format!("lane-{idx}"));
            if sub.is_dir() {
                dirs.push(sub);
            } else {
                break;
            }
        }
        return Ok(dirs);
    }
    // Existing non-empty legacy single-dir volume (e.g. `*.raftlog` directly in `dir`):
    // keep 1-lane layout so existing volumes upgrade seamlessly without migration.
    if dir.is_dir()
        && std::fs::read_dir(dir)
            .map_err(fault)?
            .next()
            .is_some()
    {
        return Ok(vec![dir.to_path_buf()]);
    }
    let lanes = requested_lanes.clamp(1, MAX_DATA_WAL_LANES);
    if lanes == 1 {
        return Ok(vec![dir.to_path_buf()]);
    }
    std::fs::create_dir_all(dir).map_err(fault)?;
    let mut dirs = Vec::with_capacity(lanes);
    for idx in 0..lanes {
        let sub = dir.join(format!("lane-{idx}"));
        std::fs::create_dir_all(&sub).map_err(fault)?;
        dirs.push(sub);
    }
    Ok(dirs)
}

fn configured_data_lanes() -> usize {
    std::env::var("SIMPLEDB_RAFT_WAL_LANES")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .map(|n| n.clamp(1, MAX_DATA_WAL_LANES))
        .unwrap_or(DEFAULT_DATA_WAL_LANES)
}

/// One independent Tokio and blocking pool per lane, with sharded Raft WAL journals
/// for Data groups (`lane-0..lane-N`) so concurrent shard writes parallelize `fdatasync`
/// while preserving group-commit batching within each lane.
pub struct Pool {
    runtime: Option<Runtime>,
    meta: bool,
    lanes: Vec<Journal>,
    outbound: mpsc::Sender<Outbound>,
}

impl Pool {
    pub fn open(dir: &Path, net: &Network, meta: bool, workers: usize) -> DbResult<Self> {
        Self::open_with_lanes(dir, net, meta, workers, configured_data_lanes())
    }

    pub fn open_with_lanes(
        dir: &Path,
        net: &Network,
        meta: bool,
        workers: usize,
        requested_lanes: usize,
    ) -> DbResult<Self> {
        let runtime = Builder::new_multi_thread()
            .worker_threads(workers.max(1))
            .max_blocking_threads(workers.max(2) * 2)
            .thread_name(if meta { "meta-raft" } else { "data-raft" })
            .enable_all()
            .build()
            .map_err(fault)?;
        let lane_dirs = match resolve_lane_dirs(dir, meta, requested_lanes) {
            Ok(d) => d,
            Err(e) => {
                runtime.shutdown_background();
                return Err(e);
            }
        };
        let mut lanes = Vec::with_capacity(lane_dirs.len());
        for lane_dir in &lane_dirs {
            match Journal::open_with_prefill(lane_dir, !meta) {
                Ok(j) => lanes.push(j),
                Err(e) => {
                    drop(lanes);
                    runtime.shutdown_background();
                    return Err(e);
                }
            }
        }
        let outbound = {
            let _guard = runtime.enter();
            net.dispatcher(1024)
        };
        Ok(Self {
            runtime: Some(runtime),
            meta,
            lanes,
            outbound,
        })
    }

    pub fn lane_count(&self) -> usize {
        self.lanes.len()
    }

    /// Primary lane journal (used directly by single-lane Meta pool).
    pub fn journal(&self) -> &Journal {
        &self.lanes[0]
    }

    /// Deterministically route a Raft group ID to its assigned WAL lane.
    #[inline]
    pub fn journal_for(&self, group_id: u64) -> &Journal {
        &self.lanes[(group_id as usize) % self.lanes.len()]
    }

    pub fn purge_log_files(&self) -> DbResult<Vec<u64>> {
        let mut purged = Vec::new();
        for j in &self.lanes {
            purged.extend(j.purge()?);
        }
        Ok(purged)
    }

    pub fn merge_writes(&self, enable: bool) {
        for j in &self.lanes {
            j.merge_writes(enable);
        }
    }

    pub fn bytes(&self) -> u64 {
        self.lanes
            .iter()
            .fold(0u64, |acc, j| acc.saturating_add(j.bytes()))
    }

    #[inline]
    pub fn fsync_ewma_us(&self) -> u64 {
        self.lanes
            .iter()
            .map(Journal::fsync_ewma_us)
            .max()
            .unwrap_or(crate::disk::FSYNC_EWMA_INIT_US)
    }

    pub fn sync_stats(&self) -> SyncStats {
        let mut total = SyncStats::default();
        for j in &self.lanes {
            let s = j.sync_stats();
            total.requests = total.requests.saturating_add(s.requests);
            total.flushes = total.flushes.saturating_add(s.flushes);
            total.merged_flushes = total.merged_flushes.saturating_add(s.merged_flushes);
            total.peak_batch = total.peak_batch.max(s.peak_batch);
            total.bytes = total.bytes.saturating_add(s.bytes);
            total.wait_us = total.wait_us.saturating_add(s.wait_us);
            total.sync_us = total.sync_us.saturating_add(s.sync_us);
            total.failures = total.failures.saturating_add(s.failures);
        }
        total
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
        let journal = self.journal_for(spec.group.id).clone();
        self.runtime
            .as_ref()
            .unwrap()
            .spawn(Peer::start(
                journal,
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

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::native::{Group, Identity};
    use uuid::Uuid;

    fn test_replica(group_id: u64) -> Replica {
        Replica {
            identity: Identity {
                cluster_uuid: Uuid::new_v4(),
                generation: 2,
            },
            group: Group {
                id: group_id,
                uuid: Uuid::new_v4(),
                name: format!("g{group_id}"),
                voters: vec![1, 2, 3],
            },
            peer: 1,
            learner: false,
        }
    }

    #[test]
    fn sharded_data_wal_routes_groups_persists_and_reopens_exact_lanes() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let net = Network::new(&crate::tests::manifest(), 1, &[7u8; 32]).unwrap();
        let r2 = test_replica(2);
        let r3 = test_replica(3);
        {
            let pool = Pool::open_with_lanes(&data_dir, &net, false, 2, 2).unwrap();
            assert_eq!(pool.lane_count(), 2);
            assert!(data_dir.join("lane-0").is_dir());
            assert!(data_dir.join("lane-1").is_dir());
            // Group 2 -> lane 0, Group 3 -> lane 1
            pool.journal_for(2).seed(&r2, b"snap-2".to_vec()).unwrap();
            pool.journal_for(3).seed(&r3, b"snap-3".to_vec()).unwrap();
            assert_eq!(pool.journal_for(2).binding(2).unwrap(), Some(r2.clone()));
            assert_eq!(pool.journal_for(2).binding(3).unwrap(), None);
            assert_eq!(pool.journal_for(3).binding(3).unwrap(), Some(r3.clone()));
            assert_eq!(pool.journal_for(3).binding(2).unwrap(), None);
            assert!(pool.bytes() > 0);
            pool.merge_writes(true);
            let _ = pool.sync_stats();
        }
        // Reopen requesting a different lane count (e.g. 4) MUST preserve the existing 2-lane layout.
        let reopened = Pool::open_with_lanes(&data_dir, &net, false, 2, 4).unwrap();
        assert_eq!(reopened.lane_count(), 2);
        assert_eq!(reopened.journal_for(2).binding(2).unwrap(), Some(r2));
        assert_eq!(reopened.journal_for(3).binding(3).unwrap(), Some(r3));
    }

    #[test]
    fn legacy_single_dir_volume_reopens_backward_compatibly_in_one_lane() {
        let dir = tempfile::tempdir().unwrap();
        let data_dir = dir.path().join("data");
        let r2 = test_replica(2);
        {
            let legacy = Journal::open(&data_dir).unwrap();
            legacy.seed(&r2, b"legacy-snap".to_vec()).unwrap();
        }
        let net = Network::new(&crate::tests::manifest(), 1, &[7u8; 32]).unwrap();
        let pool = Pool::open_with_lanes(&data_dir, &net, false, 2, 2).unwrap();
        assert_eq!(pool.lane_count(), 1);
        assert!(!data_dir.join("lane-0").exists());
        assert_eq!(pool.journal_for(2).binding(2).unwrap(), Some(r2));
    }

    // BUG-S6 (INV-RAFT-3): Multi-lane WAL sharding (`2..=8` lanes) assigns distinct Journal
    // instances per lane and `Pool::purge_log_files()` purges ALL lanes without leaking N-1 lanes.
    #[test]
    fn prop_multi_lane_wal_distinct_journals_and_full_lane_purge() {
        for num_lanes in [2usize, 3, 4, 6, 8] {
            let dir = tempfile::tempdir().unwrap();
            let data_dir = dir.path().join("data");
            let net = Network::new(&crate::tests::manifest(), 1, &[9u8; 32]).unwrap();
            let pool = Pool::open_with_lanes(&data_dir, &net, false, 2, num_lanes).unwrap();
            assert_eq!(pool.lane_count(), num_lanes);
            let mut ptrs = std::collections::HashSet::new();
            for gid in 2..(2 + num_lanes as u64 * 2) {
                let j = pool.journal_for(gid);
                ptrs.insert(j as *const Journal as usize);
                let r = test_replica(gid);
                j.seed(&r, format!("snap-{gid}").into_bytes()).unwrap();
            }
            assert_eq!(ptrs.len(), num_lanes, "every lane must map to a distinct Journal");
            // Purging the whole pool succeeds across all N lanes without error.
            let _ = pool.purge_log_files().unwrap();
        }
    }
}
