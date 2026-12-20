//! A coordinator keeps no unique state. A replacement starts from the last M
//! decision, never infers rollback from a timed-out RPC.
use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_catalog::native::admission::{Change, Command, Job, Query, Reply};
use simpledb_storage::engine::native::{Action, ResultData, gate::Witness};
use std::collections::BTreeMap;
use uuid::Uuid;

fn job(r: Reply) -> DbResult<Job> {
    match r {
        Reply::Job(Some(j)) => Ok(*j),
        _ => Err(crate::busy_err("metadata barrier unavailable")),
    }
}
impl Cluster {
    pub async fn begin_change(&self, id: Uuid, change: Change) -> DbResult<Job> {
        job(self
            .admission_command(Command::Begin { job: id, change })
            .await?)
    }
    /// A seal or reader revocation may temporarily own the catalog. Only retry
    /// Begin with the same identity and plan, never SQL execution or Finish.
    pub async fn begin_change_with_retry(&self, id: Uuid, change: Change) -> DbResult<Job> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
        let mut backoff = Duration::from_millis(10);
        loop {
            match self.begin_change(id, change.clone()).await {
                Err(DbError::ServerBusy(_)) if tokio::time::Instant::now() + backoff < deadline => {
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_millis(160));
                }
                result => return result,
            }
        }
    }
    async fn witnesses(
        &self,
        j: &Job,
        rows: &BTreeMap<u64, Vec<simpledb_storage::WriteOp>>,
    ) -> DbResult<BTreeMap<u64, Witness>> {
        stream::iter(j.groups.keys().copied().collect::<Vec<_>>())
            .map(|g| async move {
                let action = match (j.decision.is_none(), rows.get(&g)) {
                    (true, Some(ops)) => Action::Stage(j.barrier.clone(), ops.clone()),
                    _ => Action::Fence(j.barrier.clone(), j.decision.clone()),
                };
                match self.write_group(g, action).await? {
                    ResultData::Witness(w) => Ok((g, w)),
                    _ => Err(crate::cor_err("wrong barrier response")),
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await
    }
    /// A recovery worker may have finished this barrier while the original
    /// coordinator was still collecting prepare replies. Only Expose certifies
    /// the outcome, including the S3 proof required by Strict.
    pub async fn confirm_change(&self, begun: &Job, commit: bool) -> DbResult<Job> {
        let id = begun.barrier.job;
        let verify = async {
            let mut delay = 20;
            loop {
                match self.admission_query(Query::Job(Some(id))).await {
                    Ok(Reply::Job(Some(j))) => {
                        if j.barrier != begun.barrier
                            || j.change != begun.change
                            || j.decision.as_ref().is_some_and(|d| d.commit != commit)
                        {
                            return Err(DbError::WriterFenced);
                        }
                        if j.final_at.is_some() && j.decision.is_some() {
                            return Ok(*j);
                        }
                    }
                    Err(e) if e.is_retryable() || matches!(e, DbError::CommitOutcomeUnknown(_)) => {
                    }
                    Err(e) => return Err(e),
                    _ => return Err(DbError::WriterFenced),
                }
                tokio::time::sleep(Duration::from_millis(delay)).await;
                delay = (delay * 2).min(160);
            }
        };
        // A participant may still be electing a leader when the coordinator
        // loses its acknowledgement. One election can take nearly 2T (3s by
        // default), followed by the recovery worker's next pass. Use the Raft
        // request budget for this read-only check of the original job.
        tokio::time::timeout(self.baseline.settings().deadline, verify)
            .await
            .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))?
    }
    pub async fn finish_change(&self, id: Uuid, commit: bool) -> DbResult<Job> {
        self.finish_with_rows(id, commit, &Default::default()).await
    }
    pub async fn finish_with_rows(
        &self,
        id: Uuid,
        commit: bool,
        rows: &BTreeMap<u64, Vec<simpledb_storage::WriteOp>>,
    ) -> DbResult<Job> {
        let mut j = job(self.admission_query(Query::Job(Some(id))).await?)?;
        if let Some(d) = &j.decision {
            if d.commit != commit {
                return Err(DbError::WriterFenced);
            }
        } else {
            let prepared = if commit {
                self.witnesses(&j, rows).await?
            } else {
                BTreeMap::new()
            };
            j = job(self
                .admission_command(Command::Decide {
                    job: id,
                    commit,
                    prepared,
                })
                .await?)?;
        }
        if j.final_at.is_some() {
            return Ok(j);
        }
        if j.finished.is_empty() {
            let done = self.witnesses(&j, &Default::default()).await?;
            self.admission_command(Command::Finish { job: id, done })
                .await?;
        }
        if self.spec.dr.mode == simpledb_common::native::Mode::Strict {
            let job_state = job(self.admission_query(Query::Job(Some(id))).await?)?;
            let decision = job_state.decision.as_ref().ok_or(DbError::WriterFenced)?;
            // Do not submit speculative Expose commands on each poll. The
            // publication worker can seal immediately after Finish.
            let wait = async {
                loop {
                    let r = self.recovery().await?;
                    if r.active.as_ref().is_some_and(|p| {
                        std::iter::once(decision.at)
                            .chain(job_state.finished.values().map(|w| w.position))
                            .all(|v| p.through.get(&v.group).is_some_and(|i| *i >= v.index))
                    }) {
                        return Ok::<_, DbError>(());
                    }
                    tokio::time::sleep(Duration::from_millis(15)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(8), wait)
                .await
                .map_err(|_| DbError::CommitOutcomeUnknown(id.to_string()))??;
        }
        job(self.admission_command(Command::Expose(id)).await?)
    }
    pub(super) async fn resume_changes(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut tick = crate::skip_interval(Duration::from_millis(500));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,_=tick.tick()=>{}}
            if !self.net.peer(META).is_some_and(|p| p.status().is_leader()) {
                continue;
            }
            // This unbarriered lookup is only a work hint. finish_change re-reads through M.
            let Ok(MetaReply::Admission(v)) =
                self.meta.query(&MetaQuery::Admission(Query::Job(None)))
            else {
                continue;
            };
            if let Reply::Job(Some(j)) = *v {
                // Lost coordinators may have staged only a subset. A timeout
                // can request an M abort but can never override a decision.
                let commit = j.decision.as_ref().map_or_else(
                    || {
                        !matches!(&j.change,Change::Rewrite{plan,..}
                    if simpledb_common::now_unix_ms().saturating_sub(plan.commit>>18)>30_000)
                    },
                    |d| d.commit,
                );
                if let Err(e) = self.finish_change(j.barrier.job, commit).await {
                    tracing::debug!(job=%j.barrier.job,%e,"resuming catalog barrier");
                }
            }
        }
    }
}
