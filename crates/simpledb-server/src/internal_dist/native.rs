//! Native transaction RPC. Only an internal caller may consume an Applied
//! reply. A Strict external observer needs coverage of the primary and redo.
use crate::native::{Cluster, DataRead, DataReply, Demand, Snapshot};
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_common::{
    DbError, DbResult,
    native::{Applied, META, Mode, Published},
    now_unix_ms,
};
use simpledb_storage::{
    WriteOp,
    engine::native::{
        Action, ResultData,
        transaction::{Plan, Prepared, Protocol, Status, Step, Verdict},
    },
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::watch;
use uuid::Uuid;

#[derive(Clone, Debug)]
pub struct Resolved {
    pub verdict: Verdict,
    pub protection: Option<Published>,
}
pub fn visible(mode: Mode, v: &Verdict, root: Option<&Published>) -> DbResult<Resolved> {
    v.verify()?;
    let protection = match mode {
        Mode::Balanced => None,
        Mode::Strict => Some(
            root.filter(|r| v.covered(r))
                .ok_or_else(|| unknown(v.plan.id))?
                .clone(),
        ),
    };
    Ok(Resolved {
        verdict: v.clone(),
        protection,
    })
}
fn unknown(id: Uuid) -> DbError {
    DbError::CommitOutcomeUnknown(format!("transaction {id}"))
}
impl Cluster {
    pub async fn transaction_step(&self, group: u64, step: Step) -> DbResult<Status> {
        match self
            .write_group(group, Action::Transaction(Box::new(step)))
            .await?
        {
            ResultData::Transaction(status) => Ok(*status),
            _ => Err(crate::cor_err("incorrect transaction response")),
        }
    }
    pub async fn lookup_internal(&self, group: u64, tx: Uuid) -> DbResult<Option<Status>> {
        match self.read_group(group, DataRead::Transaction(tx)).await? {
            DataReply::Transaction(s) => Ok(s.map(|b| *b)),
            _ => Err(crate::cor_err("incorrect status response")),
        }
    }
    pub async fn lookup_decision(&self, primary: u64, tx: Uuid) -> DbResult<Resolved> {
        let status = self
            .lookup_internal(primary, tx)
            .await?
            .ok_or_else(|| unknown(tx))?;
        let v = status
            .verdict()
            .filter(|v| v.plan.primary == primary)
            .ok_or_else(|| unknown(tx))?;
        if let Some(ts) = v.commit
            && v.plan.protocol == Protocol::One
            && ts > v.plan.start + 1
        {
            // The original coordinator may have crashed between local apply and
            // AdvanceAtLeast. A successful status lookup has the same causal contract.
            self.timestamp(Demand {
                floor: ts,
                ..Default::default()
            })
            .await
            .map_err(|_| unknown(tx))?;
        }
        self.client_decision(v).await
    }
    pub async fn client_decision(&self, v: &Verdict) -> DbResult<Resolved> {
        let proof = if self.spec.dr.mode == Mode::Strict {
            self.recovery()
                .await
                .map_err(|_| unknown(v.plan.id))?
                .active
        } else {
            None
        };
        visible(self.spec.dr.mode, v, proof.as_ref())
    }
    pub async fn wait_for_decision(&self, v: &Verdict, budget: Duration) -> DbResult<Resolved> {
        if self.spec.dr.mode == Mode::Balanced {
            return self.client_decision(v).await;
        }
        let mut published = self.publication_updates();
        self.wake_strict_publisher();
        let wait = async {
            loop {
                match self.client_decision(v).await {
                    Err(DbError::CommitOutcomeUnknown(_)) => {
                        // A local M apply can wake us early. Entrances without
                        // M, and those missing a wakeup during a snapshot, poll
                        // the same quorum-backed check on a short deadline.
                        self.wake_strict_publisher();
                        let _ =
                            tokio::time::timeout(Duration::from_millis(5), published.changed())
                                .await;
                    }
                    r => return r,
                }
            }
        };
        tokio::time::timeout(budget, wait)
            .await
            .map_err(|_| unknown(v.plan.id))?
    }
    pub async fn start_participant(
        &self,
        id: u64,
        p: &Plan,
        writes: Vec<WriteOp>,
    ) -> DbResult<Status> {
        self.transaction_step(
            id,
            Step::Start {
                plan: p.clone(),
                writes,
                expected_lsn: 0,
                min_commit: 0,
            },
        )
        .await
    }
    pub async fn prepare_transaction(
        &self,
        p: &Plan,
        writes: BTreeMap<u64, Vec<WriteOp>>,
    ) -> DbResult<BTreeMap<u64, Prepared>> {
        if p.protocol == Protocol::One || !p.participants.keys().eq(writes.keys()) {
            return Err(DbError::WriterFenced);
        }
        let receipts = stream::iter(writes)
            .map(|(id, ops)| async move {
                match self.start_participant(id, p, ops).await? {
                    Status::Prepared(known, w) if known == *p => Ok((id, w)),
                    Status::Final { verdict, .. } if verdict.commit.is_none() => {
                        Err(DbError::TransactionAborted(p.id.to_string()))
                    }
                    _ => Err(unknown(p.id)),
                }
            })
            .buffer_unordered(8)
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        p.validate_prepares(&receipts)?;
        Ok(receipts)
    }
    /// A crash at any point after this response leaves enough information on
    /// the primary to finish all secondaries, even with S3 disconnected.
    pub async fn decide_primary(
        &self,
        p: &Plan,
        prepared: BTreeMap<u64, Prepared>,
    ) -> DbResult<Verdict> {
        let min = p.validate_prepares(&prepared)?;
        // Advance before making a commit irrevocable. A failure still permits a
        // checked rollback on the primary, never recovery by inference.
        let t = self
            .timestamp(Demand {
                floor: min - 1,
                ..Default::default()
            })
            .await?;
        if t.sealing || p.round != t.round {
            return Err(crate::busy_err("transaction round closed before decision"));
        }
        let ts = p.guard.next_commit(t.first)?;
        let step = Step::Decide {
            plan: p.clone(),
            commit: Some(ts),
            prepared,
        };
        match self.transaction_step(p.primary, step).await {
            Ok(Status::Final { verdict, .. }) => Ok(verdict),
            _ => self.read_primary(p).await,
        }
    }
    async fn read_primary(&self, p: &Plan) -> DbResult<Verdict> {
        match self.lookup_internal(p.primary, p.id).await {
            Ok(Some(Status::Final { verdict, .. })) if verdict.plan == *p => Ok(verdict),
            _ => Err(unknown(p.id)),
        }
    }
    pub async fn abort_primary(&self, p: &Plan) -> DbResult<Verdict> {
        self.abort_with_witness(p, None).await
    }
    pub(crate) async fn abort_with_witness(
        &self,
        p: &Plan,
        evidence: Option<&Prepared>,
    ) -> DbResult<Verdict> {
        let mut prepared = BTreeMap::new();
        if let Some(w) = evidence {
            let (&id, _) = p
                .participants
                .iter()
                .find(|(_, part)| part.group == w.applied.position.group)
                .ok_or(DbError::WriterFenced)?;
            prepared.insert(id, w.clone());
        }
        let step = Step::Decide {
            plan: p.clone(),
            commit: None,
            prepared,
        };
        match self.transaction_step(p.primary, step).await {
            Ok(Status::Final { verdict, .. }) => Ok(verdict),
            // A closed round rejected creation of a new record under the
            // primary's serial gate. A known decision always wins above or
            // through the normal readback on an ambiguous RPC.
            Err(DbError::ServerBusy(m)) if m == "stale recovery round" => {
                Err(DbError::ServerBusy(m))
            }
            _ => self.read_primary(p).await,
        }
    }
    async fn resolve_secondaries_proofs(&self, v: &Verdict) -> DbResult<Option<BTreeMap<u64, Applied>>> {
        v.verify()?;
        let p = &v.plan;
        if p.participants.len() == 1 {
            return Ok(None);
        }
        let ids = p
            .participants
            .keys()
            .filter(|id| **id != p.primary)
            .copied()
            .collect::<Vec<_>>();
        let proofs = stream::iter(ids)
            .map(|id| async move {
                match self.transaction_step(id, Step::Resolve(v.clone())).await? {
                    Status::Final { verdict, local, .. } if verdict == *v => Ok((id, local)),
                    _ => Err(unknown(p.id)),
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        Ok(Some(proofs))
    }
    pub async fn complete_secondaries(&self, v: &Verdict) -> DbResult<()> {
        let Some(proofs) = self.resolve_secondaries_proofs(v).await? else {
            return Ok(());
        };
        let p = &v.plan;
        self.transaction_step(p.primary, Step::Complete { tx: p.id, proofs })
            .await?;
        Ok(())
    }
    pub async fn complete_secondaries_async_primary(self: &Arc<Self>, v: &Verdict) -> DbResult<()> {
        let Some(proofs) = self.resolve_secondaries_proofs(v).await? else {
            return Ok(());
        };
        // All secondaries have durably applied the verdict; `Step::Complete` on the primary
        // is bookkeeping-only (repaired automatically by `reconcile_transaction` on crash),
        // so run it asynchronously to cut 1 full Raft RTT off every Protocol::Two commit.
        let primary = v.plan.primary;
        let tx = v.plan.id;
        let cluster = self.clone();
        tokio::spawn(async move {
            let _ = cluster
                .transaction_step(primary, Step::Complete { tx, proofs })
                .await;
        });
        Ok(())
    }
    async fn abort_on_error(&self, p: &Plan, error: DbError) -> DbResult<Verdict> {
        let v = self.abort_primary(p).await?;
        let _ = self.complete_secondaries(&v).await;
        if v.commit.is_some() {
            return Ok(v);
        }
        if self.spec.dr.mode == Mode::Strict {
            self.wait_for_decision(&v, Duration::from_secs(8)).await?;
        }
        Err(error)
    }
    pub async fn commit_internal(
        &self,
        p: &Plan,
        writes: BTreeMap<u64, Vec<WriteOp>>,
    ) -> DbResult<Verdict> {
        self.commit_and_advance(p, writes, false)
            .await
            .map(|(v, _)| v)
    }

    pub async fn commit_and_advance(
        &self,
        p: &Plan,
        writes: BTreeMap<u64, Vec<WriteOp>>,
        pin_next: bool,
    ) -> DbResult<(Verdict, Option<Snapshot>)> {
        self.commit_statement(p, writes, pin_next, None).await
    }

    /// A deferred primary key check is part of admission. Never discard it
    /// on a route change or when falling back from an optimistic proposal.
    pub async fn commit_statement(
        &self,
        p: &Plan,
        writes: BTreeMap<u64, Vec<WriteOp>>,
        pin_next: bool,
        absent: Option<bytes::Bytes>,
    ) -> DbResult<(Verdict, Option<Snapshot>)> {
        let (v, next) = self
            .commit_statement_core(p, writes, pin_next, absent)
            .await?;
        if p.protocol == Protocol::Two {
            // The durable decision outlives a failed secondary RPC. The repair
            // worker also uses this exact branch after a coordinator shutdown.
            if let Err(e) = self.complete_secondaries(&v).await {
                tracing::debug!(%e,tx=%p.id,"secondary repair pending")
            }
        }
        Ok((v, next))
    }

    /// Same durability contract as [`commit_statement`], but for `Protocol::Two`
    /// resolves secondaries synchronously and offloads bookkeeping `Step::Complete`
    /// on the primary to a background task, saving 1 Raft RTT on the commit path.
    pub async fn commit_statement_async_complete(
        self: &Arc<Self>,
        p: &Plan,
        writes: BTreeMap<u64, Vec<WriteOp>>,
        pin_next: bool,
        absent: Option<bytes::Bytes>,
    ) -> DbResult<(Verdict, Option<Snapshot>)> {
        let (v, next) = self
            .commit_statement_core(p, writes, pin_next, absent)
            .await?;
        if p.protocol == Protocol::Two {
            if let Err(e) = self.complete_secondaries_async_primary(&v).await {
                tracing::debug!(%e,tx=%p.id,"secondary repair pending")
            }
        }
        Ok((v, next))
    }

    async fn commit_statement_core(
        &self,
        p: &Plan,
        mut writes: BTreeMap<u64, Vec<WriteOp>>,
        pin_next: bool,
        absent: Option<bytes::Bytes>,
    ) -> DbResult<(Verdict, Option<Snapshot>)> {
        if !p.participants.keys().eq(writes.keys())
            || (absent.is_some()
                && (p.protocol != Protocol::One || self.spec.dr.mode != Mode::Balanced))
        {
            return Err(DbError::WriterFenced);
        }
        let v = if p.protocol == Protocol::One {
            let ops = writes.remove(&p.primary).ok_or(DbError::WriterFenced)?;
            let start = if let Some(key) = absent {
                self.conditional_start(
                    p.primary,
                    Step::Start {
                        plan: p.clone(),
                        writes: ops,
                        expected_lsn: 0,
                        min_commit: 0,
                    },
                    key,
                )
                .await
            } else {
                self.start_participant(p.primary, p, ops).await
            };
            match start {
                Ok(Status::Final { verdict, .. }) => verdict,
                Err(DbError::CommitOutcomeUnknown(_)) => self.read_primary(p).await?,
                Err(e) => return Err(e),
                _ => return Err(unknown(p.id)),
            }
        } else {
            let prepared = match self.prepare_transaction(p, writes).await {
                Ok(pr) => pr,
                Err(e) => return self.abort_on_error(p, e).await.map(|v| (v, None)),
            };
            match self.decide_primary(p, prepared).await {
                Ok(v) => v,
                Err(e @ DbError::CommitOutcomeUnknown(_)) => return Err(e),
                Err(e) => return self.abort_on_error(p, e).await.map(|v| (v, None)),
            }
        };
        let mut next = None;
        if let Some(ts) = v.commit
            && p.protocol == Protocol::One
            && ts > p.start.max(self.max_known_m_ts()) + 1
        {
            if self.optimizations.trace {
                tracing::debug!(target:"simpledb::native_perf", tx=%p.id, start=p.start, commit=ts,
                    pin_next, "mandatory timestamp advance");
            }
            // The mandatory post-apply TSO advance can also acquire the
            // protected snapshot for a subsequent statement. Never reuse
            // an unpinned ticket from before a decision or another ingress.
            if pin_next {
                next = Some(
                    self.snapshot(ts, None, false)
                        .await
                        .map_err(|_| unknown(p.id))?,
                );
            } else if ts > self.max_known_m_ts() + 1 {
                // Re-check `max_known_m_ts()` before issuing a post-commit floor RPC:
                // another concurrent transaction in the same wave may have already advanced M.
                self.timestamp(Demand {
                    floor: ts,
                    ..Default::default()
                })
                .await
                .map_err(|_| unknown(p.id))?;
            }
        }
        Ok((v, next))
    }
    pub async fn reconcile_transaction(&self, status: Status, now: u64) -> DbResult<()> {
        let p = status.plan();
        let v = if let Some(v) = status.verdict() {
            v.clone()
        } else {
            match self.lookup_internal(p.primary, p.id).await? {
                Some(Status::Final { verdict, .. }) if verdict.plan == *p => verdict,
                _ if now >= p.resolve_after_ms => {
                    let Status::Prepared(_, w) = &status else {
                        return Err(DbError::WriterFenced);
                    };
                    self.abort_with_witness(p, Some(w)).await?
                }
                _ => return Err(crate::busy_err("undecided transaction")),
            }
        };
        self.complete_secondaries(&v).await
    }
    pub(crate) async fn resolve_transactions(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut tick = crate::skip_interval(Duration::from_millis(100));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,_=tick.tick()=>{}}
            let now = now_unix_ms();
            let mut jobs = BTreeMap::new();
            for peer in self.net.peers() {
                let s = peer.status();
                if s.group == META || !s.is_leader() {
                    continue;
                }
                let Ok(m) = self.local_machine(s.group) else {
                    continue;
                };
                for status in m.unfinished() {
                    let p = status.plan();
                    // Let an active coordinator finish before dispatching duplicate repairs.
                    if now >= p.resolve_after_ms
                        || (status.verdict().is_some() && now >= p.created_ms.saturating_add(250))
                    {
                        jobs.insert(p.id, status);
                    }
                }
            }
            stream::iter(jobs.into_values())
                .for_each_concurrent(8, |s| async {
                    if let Err(e) = self.reconcile_transaction(s, now).await {
                        tracing::debug!(%e,"transaction recovery waiting")
                    }
                })
                .await;
        }
    }
}
