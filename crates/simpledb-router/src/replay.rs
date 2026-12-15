//! Keyed transaction idempotency decision record stored as primary MVCC mutation.
use crate::dist_txn::{DistributedRuntime, StagedMap};
use crate::{busy_err, conflict_err, cor_err, int_err};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_common::{DbError, DbResult};
use simpledb_server::dist_control::Control;
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_sql::DistributedPlan;
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

#[derive(Clone, Copy, PartialEq)]
pub(crate) enum ReplayRead {
    Normal,
    BeforeTurn,
    AfterTurn,
}

structs! { pub struct ReplayKey { key: Bytes, digest: [u8; 32], owner: OnceLock<String>, replayed: AtomicBool } }

fns! {
    pub(crate) fn preferred_cell(plan: &DistributedPlan) -> Option<&str> {
        match plan {
            DistributedPlan::DistributedDml { targets, .. } => Some(&targets.first()?.cell_id),
            DistributedPlan::DistributedInsert { meta, per_partition_rows, .. } => {
                Some(&meta.schema.partition.as_ref()?.placement_for(per_partition_rows.first()?.0)?.cell_id)
            }
            _ => None,
        }
    }
    fn hash(parts: &[&[u8]]) -> [u8; 32] {
        let mut sha = Sha256::new();
        for p in parts { sha.update((p.len() as u64).to_be_bytes()); sha.update(p); }
        sha.finalize().into()
    }
}
impl ReplayKey {
    fns! {
        pub fn new(principal: &str, key: &str, path: &str, db: &str, tx_id: &str, body: &[u8]) -> Self {
            let mut enc = Vec::with_capacity(33);
            enc.push(3);
            enc.extend_from_slice(&hash(&[principal.as_bytes(), key.as_bytes()]));
            Self { key: enc.into(), owner: OnceLock::new(), digest: hash(&[path.as_bytes(), db.as_bytes(), tx_id.as_bytes(), body]), replayed: AtomicBool::new(false) }
        }
        pub fn replayed(&self) -> bool { self.replayed.load(Ordering::Relaxed) }
        pub fn stage(&self, staged: &mut StagedMap, aff: &[u64]) -> DbResult<()> {
            let data = bincode::serialize(&(self.digest, aff)).map_err(int_err)?;
            staged.decision(self.owner.get().ok_or_else(|| int_err("missing decision Cell"))?, PercolatorMutation { logical_key: self.key.clone(), kind: MutationKind::Put(data.into()) })
        }
    }
    afns! {
        pub async fn lookup(&self, rt: &DistributedRuntime, slug: &str, ts: u64, preferred: Option<&str>) -> DbResult<Option<(u64, Vec<u64>)>> {
            self.lookup_phase(rt, slug, ts, preferred, ReplayRead::Normal).await
        }
        pub(crate) async fn lookup_phase(&self, rt: &DistributedRuntime, slug: &str, mut ts: u64, preferred: Option<&str>, phase: ReplayRead) -> DbResult<Option<(u64, Vec<u64>)>> {
            let boot = &rt.tso.bootstrap;
            let default = &rt.directory.default_cell.cell_id;
            // The hash excludes request contents and routing metadata: mismatched payloads,
            // moves and retries through another Router must all meet at the same MVCC key.
            let bucket = u16::from_be_bytes([self.key[1], self.key[2]]) % 4096;
            let cell = if !boot.sharded_replay.load(Ordering::Acquire) {
                default.clone()
            } else if let Some(entry) = rt.replay_owners.get(&bucket) {
                entry.value().clone()
            } else {
                let cmd = Control::ReplayOwner(bucket, preferred.unwrap_or(default).to_owned());
                let DistRpcResp::Bound(owner) = boot.call(cmd).await? else { return Err(cor_err("missing decision Cell")); };
                rt.replay_owners.insert(bucket, owner.clone());
                owner
            };
            let cell = self.owner.get_or_init(|| cell);
            // Split the same three-read budget across the fast probe and
            // post-admission lookup. A locked probe never authorizes a write.
            let reads = match phase {
                ReplayRead::Normal => 3,
                ReplayRead::BeforeTurn => 1,
                ReplayRead::AfterTurn => 2,
            };
            for attempt in 0..reads {
                if attempt > 0 { ts = rt.alloc_u64().await?; }
                match rt.rpc_cell(cell, &DistRpcReq::Replay(slug.into(), self.key.clone(), ts)).await {
                    Ok(DistRpcResp::Replay(Some((cts, raw)))) => {
                        let (dig, aff): ([u8; 32], Vec<u64>) = bincode_decode_rpc(&raw)?;
                        bail_if!(dig != self.digest, conflict_err("Idempotency-Key reused for a different request"));
                        self.replayed.store(true, Ordering::Relaxed);
                        return Ok(Some((cts, aff)));
                    }
                    Ok(DistRpcResp::Replay(None)) => return Ok(None),
                    Err(DbError::KeyLocked { .. }) if phase == ReplayRead::BeforeTurn => return Ok(None),
                    Err(DbError::KeyLocked { start_ts, ttl_ms, .. }) => {
                        rt.rpc_cell(cell, &DistRpcReq::CheckTxnStatus(TableTarget::new(slug, "", ""), self.key.clone(), start_ts, 0, ttl_ms == 0)).await?;
                        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                    }
                    Err(e) => return Err(e),
                    _ => return Err(cor_err("unexpected decision response")),
                }
            }
            Err(busy_err("prior request is still committing"))
        }
    }
}
