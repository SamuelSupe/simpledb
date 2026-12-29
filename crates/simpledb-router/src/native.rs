//! Native transaction routing. Membership changes never rehash existing keys.
mod catalog;
pub use catalog::{PartitionMutation, PartitionMutationResult};
pub(crate) mod executor;
pub use executor::sort_range_partitions_logical;
pub mod http;
pub mod locks;
mod store;
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_catalog::native::{MetaQuery, MetaReply};
use simpledb_common::{
    DbError, DbResult, TenantId, codec, config::DistributedConfig, native::Mode, now_unix_ms,
};
use simpledb_server::{
    internal_dist::native::{CommitFastOutcome, Resolved},
    native::{Cluster, DataRead, DataReply, Snapshot},
};
use simpledb_storage::{
    WriteOp,
    engine::native::transaction::{Participant, Plan, Protocol},
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use uuid::Uuid;

// The coordinator task outlives a cancelled HTTP request. Carry only
// the validated W3C trace ID into its optional proof audit.
tokio::task_local! { static TRACE_ID: String; }
pub type Changes = BTreeMap<u64, Vec<WriteOp>>;
enum CommitOutcome {
    Full(Box<Resolved>),
    FastAsync(u64),
}
pub struct TxnRouter {
    pub cluster: Arc<Cluster>,
    pub config: DistributedConfig,
}
impl TxnRouter {
    pub fn new(cluster: Arc<Cluster>) -> Self {
        Self::with_config(cluster, DistributedConfig::default())
    }
    pub fn with_config(cluster: Arc<Cluster>, config: DistributedConfig) -> Self {
        Self { cluster, config }
    }
    pub fn plan(
        &self,
        snapshot: &Snapshot,
        tenant: TenantId,
        primary: u64,
        tables: Vec<u64>,
        ops: &Changes,
    ) -> DbResult<Plan> {
        self.plan_with_baselines(snapshot, tenant, primary, tables, ops, BTreeMap::new())
    }
    pub fn plan_with_baselines(
        &self,
        snapshot: &Snapshot,
        tenant: TenantId,
        primary: u64,
        tables: Vec<u64>,
        ops: &Changes,
        key_baselines: BTreeMap<Bytes, u64>,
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
            && !self.cluster.baseline.two_phase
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
            key_baselines,
        })
    }
    pub async fn commit(&self, p: &Plan, ops: Changes, budget: Duration) -> DbResult<Resolved> {
        let (res, _) = self
            .commit_for_statement_inner(p, ops, budget, false, None, false, false)
            .await?;
        match res {
            CommitOutcome::Full(r) => Ok(*r),
            CommitOutcome::FastAsync(_) => Err(DbError::CommitOutcomeUnknown(p.id.to_string())),
        }
    }
    async fn commit_for_statement(
        &self,
        p: &Plan,
        ops: Changes,
        budget: Duration,
        pin_next: bool,
        absent: Option<Bytes>,
        absent_batch: bool,
    ) -> DbResult<(u64, Option<Snapshot>)> {
        let (res, next) = self
            .commit_for_statement_inner(p, ops, budget, pin_next, absent, absent_batch, true)
            .await?;
        let ts = match res {
            CommitOutcome::Full(r) => r.verdict.commit.ok_or(DbError::WriterFenced)?,
            CommitOutcome::FastAsync(ts) => ts,
        };
        Ok((ts, next))
    }
    #[allow(clippy::too_many_arguments)]
    async fn commit_for_statement_inner(
        &self,
        p: &Plan,
        ops: Changes,
        budget: Duration,
        pin_next: bool,
        absent: Option<Bytes>,
        absent_batch: bool,
        allow_fast_1rtt: bool,
    ) -> DbResult<(CommitOutcome, Option<Snapshot>)> {
        let c = self.cluster.clone();
        let p = p.clone();
        let id = p.id;
        let deadline = tokio::time::Instant::now() + budget;
        // A network cancellation does not cancel a dispatched primary decision.
        let ownership = c.track_commit()?;
        let trace = tracing::enabled!(target: "simpledb::protection", tracing::Level::DEBUG)
            .then(|| TRACE_ID.try_with(Clone::clone).ok())
            .flatten();
        if c.optimizations.trace {
            let trace_id = TRACE_ID.try_with(Clone::clone).unwrap_or_default();
            tracing::debug!(target: "simpledb::native_perf", %trace_id, tx=%id, group=p.primary,
                start=p.start, conditional=absent.is_some(), pin_next, "commit dispatch");
        }
        let parent_tc = simpledb_server::otel::current_trace();
        let task = tokio::spawn(async move {
            let commit_guard = ownership;
            let commit_tc = parent_tc.as_ref().map(|tc| tc.child_span());
            let run_commit = async {
                let outcome = if allow_fast_1rtt && p.protocol == Protocol::AsyncOneRtt {
                    c.commit_statement_1rtt_ex(&p, ops, pin_next, absent, absent_batch)
                        .await
                } else {
                    c.commit_statement_async_complete_ex(&p, ops, pin_next, absent, absent_batch)
                        .await
                        .map(|(v, next)| CommitFastOutcome::Decided(Box::new(v), next))
                };
                let (v, next) = match outcome {
                    Ok(CommitFastOutcome::AsyncOneRtt {
                        plan,
                        commit_ts,
                        prepared,
                    }) => {
                        let cluster = c.clone();
                        let retained = commit_guard.clone();
                        tokio::spawn(async move {
                            let _guard = retained;
                            if let Err(e) = cluster
                                .finalize_async_1rtt(&plan, commit_ts, prepared)
                                .await
                            {
                                tracing::debug!(
                                    %e,
                                    tx=%plan.id,
                                    "async 1-RTT background finalization pending recovery"
                                );
                            }
                        });
                        return Ok((None, CommitOutcome::FastAsync(commit_ts), None));
                    }
                    Ok(CommitFastOutcome::Decided(v, next)) => (*v, next),
                    Err(DbError::CommitOutcomeUnknown(_)) => {
                        // A quorum can be changing leaders while the first status
                        // probe runs. Only poll the same primary and the same plan.
                        // Absence never authorizes a fresh transaction.
                        let check = async {
                            let mut backoff = Duration::from_millis(20);
                            loop {
                                match c.lookup_decision(p.primary, id).await {
                                    Ok(res) if res.verdict.plan == p => return Ok((res.verdict, None)),
                                    Err(
                                        DbError::ServerBusy(_)
                                        | DbError::CommitOutcomeUnknown(_)
                                        | DbError::WriterFenced,
                                    ) => {}
                                    _ => return Err(DbError::CommitOutcomeUnknown(id.to_string())),
                                }
                                tokio::time::sleep(backoff).await;
                                backoff = (backoff * 2).min(Duration::from_millis(250));
                            }
                        };
                        tokio::time::timeout_at(deadline, check)
                            .await
                            .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))??
                    }
                    Err(e) => return Err(e),
                };
                if matches!(p.protocol, Protocol::Async | Protocol::AsyncOneRtt) {
                    let (cluster, decision) = (c.clone(), v.clone());
                    let retained = commit_guard.clone();
                    tokio::spawn(async move {
                        let _guard = retained;
                        if let Err(e) = cluster.complete_secondaries_async_primary(&decision).await {
                            tracing::debug!(%e, tx=%decision.plan.id, "secondary repair pending");
                        }
                    });
                }
                let r = c
                    .wait_for_decision(
                        &v,
                        deadline.saturating_duration_since(tokio::time::Instant::now()),
                    )
                    .await?;
                if v.commit.is_none() {
                    return Err(DbError::TransactionAborted(id.to_string()));
                }
                Ok((Some(v), CommitOutcome::Full(Box::new(r)), next))
            };
            let commit_res = if let Some(ref ctc) = commit_tc {
                simpledb_server::otel::CURRENT_TRACE
                    .scope(ctc.clone(), run_commit)
                    .await
            } else {
                run_commit.await
            };
            if let Some(ref ctc) = commit_tc
                && c.otel_enabled()
            {
                let proto = match p.protocol {
                    Protocol::One => "1pc",
                    Protocol::Two => "2pc",
                    Protocol::Async => "async",
                    Protocol::AsyncOneRtt => "async_1rtt",
                };
                let (ok, outcome_lbl, err_msg) = match &commit_res {
                    Ok(_) => (true, "committed", None),
                    Err(e @ DbError::TransactionAborted(_)) => (false, "aborted", Some(e.to_string())),
                    Err(e) => (false, "error", Some(e.to_string())),
                };
                c.otel_tracer().record_span_with(
                    ctc,
                    "simpledb.native.commit",
                    1,
                    ok,
                    || {
                        let mut attrs = vec![
                            ("tx.protocol".into(), proto.into()),
                            ("tx.outcome".into(), outcome_lbl.into()),
                            ("tx.participants".into(), p.participants.len().to_string()),
                            ("tx.primary_group".into(), p.primary.to_string()),
                        ];
                        if let Some(m) = err_msg {
                            attrs.push(("error.message".into(), m));
                        }
                        attrs
                    },
                );
            }
            let (v_opt, r, next) = commit_res?;
            // Never log SQL, keys or row values. An offline audit must check
            // every involved group, including the prepared secondary redo.
            if let Some(trace) = trace
                && let (Some(v), CommitOutcome::Full(resolved)) = (v_opt, &r)
            {
                let positions = std::iter::once(v.applied.position)
                    .chain(v.prepared.values().map(|part| part.applied.position))
                    .collect::<Vec<_>>();
                let proof = resolved.protection.as_ref().map(|p| (p.sequence, p.manifest));
                if let Ok(row) = serde_json::to_string(&(
                    v.commit,
                    p.round,
                    positions,
                    proof,
                    p.protocol,
                    p.guard.identity,
                    trace,
                )) {
                    tracing::debug!(target: "simpledb::protection", "native-decision {row}");
                }
            }
            Ok((r, next))
        });
        tokio::time::timeout_at(deadline, task)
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
        let q = DataRead::PointAccess {
            access: simpledb_storage::engine::native::gate::Access {
                instance: snap.instance,
                ts: snap.ts.min(f.visible_ts),
                proof: snap.ticket.guard,
                tables: vec![],
                schema: snap.ticket.schema,
                epoch: f.epoch,
            },
            key: self.key.clone(),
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
