//! Keyed transaction idempotency decision record stored as primary MVCC mutation.
use crate::dist_txn::{DistributedRuntime, StagedMap};
use crate::{busy_err, conflict_err, cor_err, int_err};
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_common::{DbError, DbResult};
use simpledb_server::internal_dist::bincode_decode_rpc;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use simpledb_storage::{MutationKind, PercolatorMutation};
use std::sync::atomic::{AtomicBool, Ordering};

structs! { pub struct ReplayKey { key: Bytes, digest: [u8; 32], replayed: AtomicBool } }

fns! {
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
            Self { key: enc.into(), digest: hash(&[path.as_bytes(), db.as_bytes(), tx_id.as_bytes(), body]), replayed: AtomicBool::new(false) }
        }
        pub fn replayed(&self) -> bool { self.replayed.load(Ordering::Relaxed) }
        pub fn stage(&self, rt: &DistributedRuntime, staged: &mut StagedMap, aff: &[u64]) -> DbResult<()> {
            let data = bincode::serialize(&(self.digest, aff)).map_err(int_err)?;
            staged.decision(&rt.directory.default_cell.cell_id, PercolatorMutation { logical_key: self.key.clone(), kind: MutationKind::Put(data.into()) })
        }
    }
    afns! {
        pub async fn lookup(&self, rt: &DistributedRuntime, slug: &str, mut ts: u64) -> DbResult<Option<(u64, Vec<u64>)>> {
            let cell = &rt.directory.default_cell.cell_id;
            for attempt in 0..3 {
                if attempt > 0 { ts = rt.alloc_u64().await?; }
                match rt.rpc_cell(cell, &DistRpcReq::Replay(slug.into(), self.key.clone(), ts)).await {
                    Ok(DistRpcResp::Replay(Some((cts, raw)))) => {
                        let (dig, aff): ([u8; 32], Vec<u64>) = bincode_decode_rpc(&raw)?;
                        bail_if!(dig != self.digest, conflict_err("Idempotency-Key reused for a different request"));
                        self.replayed.store(true, Ordering::Relaxed);
                        return Ok(Some((cts, aff)));
                    }
                    Ok(DistRpcResp::Replay(None)) => return Ok(None),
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
