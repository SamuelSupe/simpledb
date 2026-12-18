//! Native transaction routing. Membership changes never rehash existing keys.
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_catalog::native::{MetaQuery, MetaReply};
use simpledb_common::{
    DbError, DbResult, TenantId, codec, config::DistributedConfig, native::Mode, now_unix_ms,
};
use simpledb_server::{
    internal_dist::native::Resolved,
    native::{Cluster, DataRead, DataReply, Snapshot},
};
use simpledb_storage::{
    WriteOp,
    engine::native::transaction::{Participant, Plan, Protocol},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use uuid::Uuid;

pub type Changes = BTreeMap<u64, Vec<WriteOp>>;
pub struct TxnRouter {
    pub cluster: Arc<Cluster>,
    pub config: DistributedConfig,
}
impl TxnRouter {
    pub fn new(cluster: Arc<Cluster>) -> Self {
        Self {
            cluster,
            config: Default::default(),
        }
    }
    pub fn plan(
        &self,
        snapshot: &Snapshot,
        tenant: TenantId,
        primary: u64,
        tables: Vec<u64>,
        ops: &Changes,
    ) -> DbResult<Plan> {
        if !ops.contains_key(&primary) || snapshot.ts != snapshot.ticket.first {
            return Err(DbError::ReadOnly);
        }
        let spec = &self.cluster.spec;
        let mut participants = BTreeMap::new();
        for g in spec.groups().skip(1) {
            if let Some(writes) = ops.get(&g.id) {
                participants.insert(g.id, Participant::new(g.uuid, 1, writes)?);
            }
        }
        if participants.len() != ops.len() {
            return Err(DbError::WriterFenced);
        }
        let c = &self.config;
        let keys = ops.values().map(|v| v.len()).sum::<usize>();
        let secondary_bytes = ops
            .iter()
            .filter(|(id, _)| **id != primary)
            .flat_map(|(_, w)| w)
            .map(|op| op.key().len() + 4)
            .sum::<usize>();
        let protocol = if participants.len() == 1 {
            Protocol::One
        } else if spec.dr.mode == Mode::Balanced
            && !c.dr_strict
            && c.async_commit
            && keys <= c.async_commit_max_keys
            && secondary_bytes <= c.async_commit_max_secondary_bytes
        {
            Protocol::Async
        } else {
            Protocol::Two
        };
        let created_ms = now_unix_ms();
        Ok(Plan {
            id: Uuid::new_v4(),
            tenant,
            primary,
            tables,
            start: snapshot.ts,
            instance: snapshot.instance,
            round: snapshot.ticket.round,
            schema: snapshot.ticket.schema,
            guard: snapshot.ticket.guard,
            protocol,
            participants,
            created_ms,
            resolve_after_ms: created_ms.saturating_add(u64::from(c.lock_ttl_ms)),
        })
    }
    pub async fn commit(&self, p: &Plan, ops: Changes, budget: Duration) -> DbResult<Resolved> {
        let c = self.cluster.clone();
        let p = p.clone();
        let id = p.id;
        // A network cancellation does not cancel a dispatched primary decision.
        let task = tokio::spawn(async move {
            let v = c.commit_internal(&p, ops).await?;
            let r = c.wait_for_decision(&v, budget).await?;
            if v.commit.is_none() {
                return Err(DbError::TransactionAborted(id.to_string()));
            }
            Ok(r)
        });
        tokio::time::timeout(budget, task)
            .await
            .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
            .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
    }
    pub async fn owner(&self, bucket: u16) -> DbResult<u64> {
        match self.cluster.read_meta(MetaQuery::Bucket(bucket)).await? {
            MetaReply::Owner(id) => Ok(id),
            _ => Err(DbError::ServerBusy("replay map not ready".into())),
        }
    }
}
fn digest(inputs: &[&[u8]]) -> [u8; 32] {
    let mut sha = Sha256::new();
    for v in inputs {
        sha.update((v.len() as u64).to_be_bytes());
        sha.update(v);
    }
    sha.finalize().into()
}
pub struct Replay {
    pub bucket: u16,
    pub key: Bytes,
    identity: [u8; 32],
}
impl Replay {
    pub fn new(
        tenant: TenantId,
        subject: &str,
        key: &str,
        path: &str,
        db: &str,
        tx: &str,
        body: &[u8],
    ) -> Self {
        let k = digest(&[subject.as_bytes(), key.as_bytes()]);
        Self {
            key: codec::encode_idem_key(tenant, &format!("native/{}", hex::encode(k))),
            bucket: u16::from_be_bytes([k[0], k[1]]) % 4096,
            identity: digest(&[path.as_bytes(), db.as_bytes(), tx.as_bytes(), body]),
        }
    }
    pub fn mutation(&self, result: &[u8], expires_ms: u64) -> WriteOp {
        let mut data = Vec::with_capacity(32 + result.len());
        data.extend(self.identity);
        data.extend(result);
        WriteOp::Put {
            key: self.key.clone(),
            value: codec::encode_idem_value(expires_ms, &data),
        }
    }
    pub async fn lookup(
        &self,
        router: &TxnRouter,
        snap: &Snapshot,
    ) -> DbResult<Option<(u64, Bytes)>> {
        let owner = router.owner(self.bucket).await?;
        let (_, f) = router.cluster.read_barrier(owner, snap, vec![]).await?;
        if router.cluster.spec.dr.mode == Mode::Strict && f.protected_lsn < f.lsn {
            return Err(DbError::ServerBusy("replay publication pending".into()));
        }
        let q = DataRead::Point {
            key: self.key.clone(),
            ts: Some(snap.ts.min(f.visible_ts)),
        };
        match router.cluster.read_group(owner, q).await? {
            DataReply::Point(Some((ts, raw))) => {
                if codec::is_idem_value_expired(&raw, now_unix_ms()) {
                    return Ok(None);
                }
                let (_, data) = codec::decode_idem_value(&raw);
                if data.get(..32) != Some(&self.identity) {
                    return Err(DbError::WriteConflict(
                        "Idempotency-Key reused for a different request".into(),
                    ));
                }
                Ok(Some((ts, data.slice(32..))))
            }
            DataReply::Point(None) => Ok(None),
            _ => Err(DbError::Corruption("unexpected replay response".into())),
        }
    }
}
