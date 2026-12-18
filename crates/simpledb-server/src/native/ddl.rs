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
    async fn witnesses(&self, j: &Job) -> DbResult<BTreeMap<u64, Witness>> {
        stream::iter(j.groups.keys().copied().collect::<Vec<_>>())
            .map(|g| async move {
                match self
                    .write_group(g, Action::Fence(j.barrier.clone(), j.decision.clone()))
                    .await?
                {
                    ResultData::Witness(w) => Ok((g, w)),
                    _ => Err(crate::cor_err("wrong barrier response")),
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await
    }
    pub async fn finish_change(&self, id: Uuid, commit: bool) -> DbResult<Job> {
        let mut j = job(self.admission_query(Query::Job(Some(id))).await?)?;
        if let Some(d) = &j.decision {
            if d.commit != commit {
                return Err(DbError::WriterFenced);
            }
        } else {
            let prepared = if commit {
                self.witnesses(&j).await?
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
            let done = self.witnesses(&j).await?;
            self.admission_command(Command::Finish { job: id, done })
                .await?;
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
            if let Reply::Job(Some(j)) = *v
                && let Err(e) = self
                    .finish_change(j.barrier.job, j.decision.is_none_or(|d| d.commit))
                    .await
            {
                tracing::debug!(job=%j.barrier.job,%e,"resuming catalog barrier");
            }
        }
    }
}
