//! A completed M/D barrier authorizes removal of obsolete MVCC versions
//! on future merges. It never authorizes deleting an object from S3.
use super::*;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::admission::{Change, Collection, Query, Reply};
use simpledb_common::{native::Position, timestamp::TSO_LOGICAL_BITS};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
pub struct Collect {
    pub job: Uuid,
    pub through: u64,
    pub retain_secs: u64,
    pub apply: bool,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct CollectionReport {
    pub request: Collect,
    pub limits: Collection,
    pub eligible: bool,
    pub completed: Option<Position>,
    pub witnesses: usize,
}

pub async fn collect_native(net: &Network, request: Collect) -> DbResult<CollectionReport> {
    match rpc::meta_admin(net, rpc::Call::Collect(request)).await? {
        rpc::Reply::Collected(report) => Ok(report),
        _ => Err(DbError::WriterFenced),
    }
}
impl Cluster {
    pub(super) async fn collect(&self, request: Collect) -> DbResult<CollectionReport> {
        let Collect {
            job,
            through,
            retain_secs,
            apply,
        } = request;
        let retain_ms = retain_secs
            .checked_mul(1000)
            .filter(|ms| *ms >= 10_000)
            .ok_or_else(|| crate::sem_err("history retention must be at least ten seconds"))?;
        if job.is_nil() || through == 0 {
            return Err(crate::sem_err("expected nonzero GC job and timestamp"));
        }
        let wall_ts = simpledb_common::now_unix_ms()
            .checked_mul(1 << TSO_LOGICAL_BITS)
            .ok_or(DbError::WriterFenced)?;
        let Reply::Collection(limits) = self
            .admission_query(Query::Collection { wall_ts, retain_ms })
            .await?
        else {
            return Err(DbError::WriterFenced);
        };
        // Reuse the original time observation even across an M failover.
        let Reply::Job(prior) = self.admission_query(Query::Job(Some(job))).await? else {
            return Err(DbError::WriterFenced);
        };
        let eligible =
            !limits.changing && through > limits.current && through <= limits.max_through;
        let mut report = CollectionReport {
            request,
            limits,
            eligible,
            completed: None,
            witnesses: 0,
        };
        let begun = if let Some(j) = prior {
            if !matches!(j.change,Change::Collect {through:t,retain_ms:r,..} if t==through && r==retain_ms)
                || j.decision.as_ref().is_some_and(|d| !d.commit)
            {
                return Err(DbError::WriterFenced);
            }
            if j.final_at.is_some() {
                report.completed = j.final_at;
                report.witnesses = j.finished.len();
                return Ok(report);
            }
            *j
        } else if apply {
            if !eligible {
                return Err(crate::busy_err(
                    "history retained by a reader, backup, time boundary or metadata change",
                ));
            }
            self.begin_change(
                job,
                Change::Collect {
                    through,
                    now: limits.now,
                    retain_ms,
                },
            )
            .await?
        } else {
            return Ok(report);
        };
        if apply {
            let done = match self.finish_change(job, true).await {
                Ok(done) => done,
                Err(e) => {
                    tracing::debug!(%job, %e, "checking GC outcome after incomplete acknowledgement");
                    self.confirm_change(&begun, true).await?
                }
            };
            if done.final_at.is_none() || done.finished.len() != self.spec.streams.len() {
                return Err(DbError::CommitOutcomeUnknown(job.to_string()));
            }
            report.completed = done.final_at;
            report.witnesses = done.finished.len();
        }
        Ok(report)
    }
}
