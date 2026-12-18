use super::*;
use futures::{StreamExt, stream};
use model::Command;
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Administration {
    Status(Option<Uuid>),
    Permit { job: Uuid, revision: u64 },
    SetAutomation(model::Switch),
    Submit { request: Request, preview: bool },
    Cancel { job: Uuid, revision: u64 },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Report {
    pub health: Health,
    pub directory: Directory,
    pub job: Option<Job>,
    pub blocked: Option<String>,
}

pub async fn administer(net: &Network, admin: Administration) -> DbResult<Report> {
    let mut last = wait("no responding M leader");
    let mut candidates = net.nodes();
    candidates.reverse();
    let mut visited = std::collections::BTreeSet::new();
    let cmd = Call::Admin(admin);
    while let Some(id) = candidates.pop() {
        if id == 0 || !visited.insert(id) {
            continue;
        }
        match remote(net, id, &cmd).await {
            Ok(Ok(Reply::Admin(r))) => return Ok(*r),
            Ok(Ok(Reply::Redirect(id))) => candidates.push(id),
            Ok(Err(e)) => return Err(e),
            Err(e) => last = e,
            _ => return Err(DbError::WriterFenced),
        }
    }
    Err(last)
}

impl Cluster {
    pub(super) async fn node_info(&self, d: &Directory, id: u64) -> DbResult<Info> {
        let node = d.nodes.get(&id).ok_or(DbError::WriterFenced)?;
        let info = if id == self.net.local() {
            self.info()
        } else {
            inspect(&self.net, id).await?
        };
        if info.node != id || info.store_id != node.store_id || info.identity != self.spec.identity
        {
            return Err(DbError::WriterFenced);
        }
        Ok(info)
    }
    async fn capacity(&self, d: &Directory, joining: bool) -> DbResult<Resources> {
        let mut r = Resources::default();
        let mut healthy = BTreeMap::<u64, usize>::new();
        let mut q = stream::iter(d.nodes.keys().copied().collect::<Vec<_>>())
            .map(|id| self.node_info(d, id))
            .buffer_unordered(8);
        while let Some(item) = q.next().await {
            let info = match item {
                Ok(info) => info,
                Err(_) => continue,
            };
            r.free.insert(info.node, info.available);
            for s in info.groups {
                if let Some(p) = d.placements.get(&s.group)
                    && p.peers.get(&s.peer) == Some(&info.node)
                    && s.fault.is_none()
                    && s.leader != 0
                    && s.voters.len() == 3
                    && s.outgoing.is_empty()
                    && s.learners.is_empty()
                    && s.voters.iter().all(|v| p.peers.contains_key(v))
                {
                    *healthy.entry(s.group).or_default() += 1;
                    let bytes = info.bytes.get(&s.group).copied().unwrap_or_default();
                    let entry = r.bytes.entry(s.group).or_default();
                    *entry = (*entry).max(bytes);
                }
            }
        }
        r.degraded = d.placements.keys().any(|id| healthy.get(id) != Some(&3));
        if joining
            && d.placements
                .keys()
                .any(|id| healthy.get(id).copied().unwrap_or_default() < 2)
        {
            return Err(wait("joining while a group lacks a confirmed majority"));
        }
        if !joining && r.degraded {
            return Err(wait(
                "all current voters must be healthy for planned movement",
            ));
        }
        Ok(r)
    }
    pub(super) async fn record(&self, cmd: Command) -> DbResult<Job> {
        match self
            .write_meta(MetaCommand::Schedule(Box::new(cmd)))
            .await?
        {
            MetaReply::Job(Some(j)) => Ok(*j),
            _ => Err(DbError::WriterFenced),
        }
    }
    async fn job(&self, id: Uuid) -> DbResult<Option<Job>> {
        match self.read_meta(MetaQuery::Job(id)).await? {
            MetaReply::Job(j) => Ok(j.map(|j| *j)),
            _ => Err(DbError::WriterFenced),
        }
    }
    pub(in crate::native) async fn admin(&self, cmd: &Administration) -> DbResult<Report> {
        let mut d = self.directory().await?;
        let job = match cmd {
            Administration::SetAutomation(op) => {
                let MetaReply::Directory(new) = self
                    .write_meta(MetaCommand::SetAutomation(op.clone()))
                    .await?
                else {
                    return Err(DbError::WriterFenced);
                };
                d = *new;
                d.fleet.current.clone()
            }
            Administration::Permit { job, revision } => {
                let j = d
                    .fleet
                    .current
                    .as_ref()
                    .filter(|j| {
                        j.request.job == *job
                            && d.fleet.revision == *revision
                            && j.phase == Phase::Offline
                    })
                    .ok_or(DbError::WriterFenced)?;
                self.permit(&d, j).await?;
                Some(j.clone())
            }
            Administration::Status(None) => d.fleet.current.clone(),
            Administration::Status(Some(id)) => {
                if let Some(j) = d.fleet.current.as_ref().filter(|j| j.request.job == *id) {
                    Some(j.clone())
                } else {
                    // Historical jobs are immutable. Do not pair two live
                    // observations from different revisions.
                    let old = self.job(*id).await?;
                    if old.as_ref().is_some_and(Job::running) {
                        d = self.directory().await?;
                        if let Some(j) = d.fleet.current.as_ref().filter(|j| j.request.job == *id) {
                            Some(j.clone())
                        } else {
                            self.job(*id).await?
                        }
                    } else {
                        old
                    }
                }
            }
            Administration::Submit { request, preview } => {
                if !matches!(
                    request.intent,
                    Intent::Join(_) | Intent::Drain(_) | Intent::Maintain(_)
                ) {
                    return Err(DbError::WriterFenced);
                }
                if let Some(old) = self.job(request.job).await? {
                    if old.request != *request {
                        return Err(DbError::WriteConflict(
                            "administrative job identity reused".into(),
                        ));
                    }
                    Some(old)
                } else {
                    if let Intent::Join(n) = &request.intent {
                        let u = reqwest::Url::parse(&n.internal).map_err(crate::sem_err)?;
                        if u.scheme() == "http"
                            && !matches!(u.host_str(), Some("127.0.0.1" | "localhost" | "[::1]"))
                            || u.scheme()
                                != reqwest::Url::parse(&self.member.internal)
                                    .map_err(crate::sem_err)?
                                    .scheme()
                        {
                            return Err(crate::sem_err("peer TLS policy mismatch"));
                        }
                    }
                    if let Intent::Maintain(t) = &request.intent {
                        self.preflight(&d, t).await?;
                    }
                    let capacity = self
                        .capacity(&d, matches!(request.intent, Intent::Join(_)))
                        .await?;
                    if *preview {
                        Some(
                            d.plan(
                                &self.spec,
                                request,
                                &capacity,
                                self.net
                                    .peer(META)
                                    .ok_or(DbError::WriterFenced)?
                                    .read_index()
                                    .await?,
                            )?,
                        )
                    } else {
                        let result = self
                            .record(Command::Submit(request.clone(), capacity))
                            .await?;
                        d = self.directory().await?;
                        Some(result)
                    }
                }
            }
            Administration::Cancel { job, revision } => {
                let old = self.job(*job).await?.ok_or(DbError::WriterFenced)?;
                if old.cancel {
                    Some(old)
                } else {
                    let result = self
                        .record(Command::Cancel {
                            job: *job,
                            revision: *revision,
                        })
                        .await?;
                    d = self.directory().await?;
                    Some(result)
                }
            }
        };
        Ok(Report {
            health: self.topology.health.read().clone(),
            directory: d,
            job,
            blocked: self.topology.blocked.read().clone(),
        })
    }

    pub(in crate::native) async fn quiesce(&self, job: Uuid, resume: bool) -> DbResult<Uuid> {
        let _lock = self.topology.local_serial.lock().await;
        let d = self.directory().await?;
        let id = self.net.local();
        if self.topology.revision() < d.fleet.revision
            || !d.fleet.quiescing(id, self.clock.instance())
            || d.fleet
                .current
                .as_ref()
                .is_none_or(|j| j.request.job != job || resume != j.cancel)
        {
            return Err(wait("drain authorization changed or is not installed"));
        }
        if resume {
            self.resume_instance().await?;
        } else {
            self.drain_instance().await?;
        }
        Ok(self.clock.instance())
    }
    pub(super) async fn drain_ack(&self, d: &Directory, j: &Job, resume: bool) -> DbResult<()> {
        let id = j.request.intent.node();
        let instance = if id == self.net.local() {
            self.quiesce(j.request.job, resume).await?
        } else {
            let Reply::Quiesced(i) = remote(
                &self.net,
                id,
                &Call::Quiesce {
                    job: j.request.job,
                    resume,
                },
            )
            .await??
            else {
                return Err(DbError::WriterFenced);
            };
            i
        };
        let info = self.node_info(d, id).await?;
        if info.instance != instance
            || (!resume && self.clock_state().await?.floors.contains_key(&instance))
        {
            return Err(wait("reader protection still active"));
        }
        Ok(())
    }
    async fn next_step(&self, d: &Directory, j: &Job) -> DbResult<Evidence> {
        let node = j.request.intent.node();
        match j.phase {
            Phase::Quiescing | Phase::Offline => self.maintenance_step(d, j).await,
            Phase::Transferring => self.observe_transfer(d, j).await,
            Phase::Joining => {
                let info = self.node_info(d, node).await?;
                if !info.sql_ready || info.revision < d.fleet.revision || !info.groups.is_empty() {
                    return Err(wait("joining SQL process is not ready"));
                }
                if info
                    .available
                    .saturating_sub(self.spec.dr.reserve_disk_bytes)
                    < j.reserved.get(&node).copied().unwrap_or_default()
                {
                    return Err(wait("joining disk cannot satisfy reservation"));
                }
                Ok(Evidence::Ready)
            }
            Phase::Draining => {
                self.drain_ack(d, j, false).await?;
                Ok(Evidence::Ready)
            }
            Phase::Finalizing => {
                let mut departing = None;
                if matches!(j.request.intent, Intent::Drain(_)) {
                    self.drain_ack(d, j, j.cancel).await?;
                    if !j.cancel {
                        let info = self.node_info(d, node).await?;
                        if info.revision < d.fleet.revision
                            || !info.groups.is_empty()
                            || !d.hosts(node).is_empty()
                        {
                            return Err(wait("departing node still holds group state"));
                        }
                        // A previous group's last observation may be stale by
                        // the time M finishes the last move. Recheck all voters.
                        self.capacity(d, false).await?;
                        departing = Some(info.instance);
                        let r = self.recovery().await?;
                        let publisher = self
                            .backup
                            .publisher
                            .read()
                            .clone()
                            .ok_or_else(|| wait("publisher handoff"))?;
                        if Some(publisher.authority()) != r.grant
                            || publisher.authority().node == node
                            || publisher.authority().grant.term
                                != self
                                    .net
                                    .peer(META)
                                    .ok_or(DbError::WriterFenced)?
                                    .status()
                                    .term
                        {
                            return Err(wait("new M publisher has not taken over"));
                        }
                    }
                }
                Ok(Evidence::Finished(departing))
            }
            _ => {
                let m = j.current().ok_or(DbError::WriterFenced)?;
                let reply = self
                    .route(
                        m.group,
                        &Call::Handoff {
                            group: m.group,
                            job: j.request.job,
                            revision: d.fleet.revision,
                        },
                    )
                    .await?;
                let Reply::Handoff(result) = reply else {
                    return Err(DbError::WriterFenced);
                };
                Ok(result)
            }
        }
    }
    async fn schedule_step(&self) -> DbResult<()> {
        let d = self.directory().await?;
        let Some(j) = &d.fleet.current else {
            return Ok(());
        };
        let evidence = self.next_step(&d, j).await?;
        self.record(Command::Advance {
            job: j.request.job,
            revision: d.fleet.revision,
            evidence,
            observed_ms: simpledb_common::now_unix_ms(),
        })
        .await?;
        Ok(())
    }
    pub(in crate::native) async fn schedule(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut tick = crate::skip_interval(Duration::from_millis(100));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>return,_=tick.tick()=>{}}
            if !self.net.peer(META).is_some_and(|p| p.status().is_leader())
                || !self
                    .topology
                    .load()
                    .is_some_and(|d| d.fleet.current.is_some())
            {
                *self.topology.blocked.write() = None;
                continue;
            }
            let outcome = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>return,r=self.schedule_step()=>r};
            *self.topology.blocked.write() = outcome.err().map(|e| e.to_string());
        }
    }
}
