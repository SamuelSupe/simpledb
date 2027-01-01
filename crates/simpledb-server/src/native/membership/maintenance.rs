//! Planned restart. HTTP admission can reopen while local voters recover.
//! The next placement operation needs an independent all-group proof.
use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use model::{Checkpoint, Maintenance, NATIVE_FORMAT, Pod};
use simpledb_common::native::Position;
use tokio::time::{Instant, sleep, timeout};

pub(in crate::native) fn pod_identity() -> DbResult<Option<Pod>> {
    fn read(key: &str) -> DbResult<Option<Uuid>> {
        std::env::var_os(key)
            .map(|v| {
                v.to_str()
                    .and_then(|v| v.parse::<Uuid>().ok())
                    .filter(|u| !u.is_nil())
                    .ok_or_else(|| crate::sem_err(format!("invalid {key}")))
            })
            .transpose()
    }
    match (read("SIMPLEDB_POD_UID")?, read("SIMPLEDB_PVC_UID")?) {
        (None, None) => Ok(None),
        (Some(uid), Some(pvc)) => Ok(Some(Pod { uid, pvc })),
        _ => Err(crate::sem_err("both Pod and PVC identities are required")),
    }
}

#[derive(PartialEq, Eq, Clone, Copy)]
enum Stage {
    Preflight,
    StoppedAdmission,
    Recovered,
}

fn target(j: &Job) -> DbResult<&Maintenance> {
    let Intent::Maintain(t) = &j.request.intent else {
        return Err(DbError::WriterFenced);
    };
    Ok(t)
}

fn verify_voters(
    d: &Directory,
    nodes: &BTreeMap<u64, Info>,
    proof: &Checkpoint,
    offline: Option<u64>,
) -> DbResult<()> {
    for (&g, p) in &d.placements {
        let Some(b) = proof.barriers.get(&g) else {
            return Err(DbError::WriterFenced);
        };
        let voters = health::voters(nodes, g, &p.peers);
        let leader = voters
            .iter()
            .copied()
            .find(|s| s.is_leader() && s.serving)
            .ok_or_else(|| wait(format!("no serving leader for group {g}")))?;
        if voters.len() != p.peers.len()
            || p.group.uuid != b.group
            || leader.term != b.term
            || offline.is_some_and(|n| p.peers.get(&leader.peer) == Some(&n))
            || voters.iter().any(|s| {
                s.leader != leader.peer
                    || s.term != leader.term
                    || s.config_index != leader.config_index
                    || s.config_index > b.index
                    || s.applied < b.index
                    || s.stable < b.index
                    || (s.peer != leader.peer
                        && (leader.last_ack_ms.get(&s.peer).is_none_or(|a| *a > 1500)
                            || leader.matched.get(&s.peer).is_none_or(|i| *i < b.index)))
            })
        {
            return Err(wait(format!(
                "group {g} needs {} stable voters through index {}",
                p.peers.len(),
                b.index
            )));
        }
    }
    Ok(())
}

impl Cluster {
    async fn maintenance_barriers(&self, d: &Directory, info: &Info) -> DbResult<Checkpoint> {
        let barriers = stream::iter(d.placements.keys().copied().collect::<Vec<_>>())
            .map(|g| async move {
                match self.route(g, &Call::Barrier(g)).await? {
                    Reply::Barrier(b) => Ok((g, b)),
                    _ => Err(DbError::WriterFenced),
                }
            })
            .buffer_unordered(8)
            .try_collect()
            .await?;
        Ok(Checkpoint {
            instance: info.instance,
            pod: info.pod,
            barriers,
        })
    }

    async fn sample(
        &self,
        d: &Directory,
        t: &Maintenance,
        proof: &Checkpoint,
        stage: Stage,
    ) -> DbResult<BTreeMap<u64, Uuid>> {
        let nodes = self.inventory(d).await;
        let offline = (stage == Stage::StoppedAdmission).then_some(t.node);
        if nodes.len() != d.nodes.len()
            || nodes.values().any(|i| {
                i.revision != d.fleet.revision
                    || i.native_format != t.format
                    || i.available <= self.spec.dr.reserve_disk_bytes
                    || !i.restoring.is_empty()
                    || !i.mount_errors.is_empty()
                    || i.sql_ready == (Some(i.node) == offline)
            })
        {
            return Err(wait(
                "SQL admission, format, disk, snapshot or membership not ready",
            ));
        }
        let i = nodes.get(&t.node).ok_or(DbError::WriterFenced)?;
        if i.instance != proof.instance || i.pod != proof.pod || i.store_id != t.store {
            return Err(DbError::WriterFenced);
        }
        verify_voters(d, &nodes, proof, offline)?;
        Ok(nodes.into_iter().map(|(n, i)| (n, i.instance)).collect())
    }

    async fn verified(
        &self,
        d: &Directory,
        t: &Maintenance,
        i: &Info,
        stage: Stage,
    ) -> DbResult<Checkpoint> {
        let proof = self.maintenance_barriers(d, i).await?;
        let started = Instant::now();
        // Do not chase a moving commit index under writes. Discard the entire
        // observation on any new incarnation, term change or missing sample.
        let instances = loop {
            match self.sample(d, t, &proof, stage).await {
                Ok(map) => break map,
                Err(e) if started.elapsed() >= Duration::from_millis(850) => return Err(e),
                Err(_) => sleep(Duration::from_millis(60)).await,
            }
        };
        if stage == Stage::Recovered {
            for _ in 0..3 {
                sleep(Duration::from_millis(550)).await;
                if self.sample(d, t, &proof, stage).await? != instances {
                    return Err(wait("voter restarted during confirmation"));
                }
            }
        }
        let next = self.directory().await?;
        if next.fleet.revision != d.fleet.revision
            || !self.net.peer(META).is_some_and(|p| {
                let s = p.status();
                s.is_leader() && s.serving && s.term == proof.barriers[&META].term
            })
        {
            return Err(DbError::WriterFenced);
        }
        Ok(proof)
    }

    pub(super) async fn preflight(&self, d: &Directory, t: &Maintenance) -> DbResult<()> {
        if d.fleet.current.is_some() || t.format != NATIVE_FORMAT {
            return Err(wait("placement lock held or incompatible format"));
        }
        let info = self.node_info(d, t.node).await?;
        if t.pod != info.pod || t.instance != info.instance || t.store != info.store_id {
            return Err(DbError::WriterFenced);
        }
        self.check_shared_store().await?;
        self.verified(d, t, &info, Stage::Preflight).await?;
        Ok(())
    }

    pub(super) async fn yield_for_restart(
        &self,
        p: &Peer,
        d: &Directory,
        j: &Job,
        s: &Status,
        at: Position,
    ) -> DbResult<Evidence> {
        let t = target(j)?;
        if !t.matches(self.net.local(), self.clock.instance()) || self.pod != t.pod {
            return Err(DbError::WriterFenced);
        }
        let peers = &d.placements[&s.group].peers;
        if !health::exact(s, peers) || peers.get(&s.peer) != Some(&t.node) {
            return Err(wait("unstable placement"));
        }
        for (&to, &node) in peers {
            if to == s.peer
                || s.matched.get(&to).is_none_or(|i| *i < at.index)
                || s.last_ack_ms.get(&to).is_none_or(|age| *age > 1500)
            {
                continue;
            }
            let Ok(info) = self.node_info(d, node).await else {
                continue;
            };
            if info.revision == d.fleet.revision
                && info.sql_ready
                && info.native_format == t.format
                && info.restoring.is_empty()
                && info.mount_errors.is_empty()
                && info.groups.iter().any(|f| {
                    f.group == s.group
                        && f.peer == to
                        && health::exact(f, peers)
                        && f.term == s.term
                        && f.leader == s.peer
                        && f.config_index == s.config_index
                        && f.stable >= at.index
                        && f.applied >= at.index
                })
            {
                p.transfer_if(to, s).await?;
                return Err(wait("verifying a new leader"));
            }
        }
        Err(wait("no caught-up leadership target"))
    }

    async fn prepare_outage(&self, d: &Directory, j: &Job, i: &Info) -> DbResult<Checkpoint> {
        let t = target(j)?;
        if i.instance != t.instance || i.pod != t.pod || i.store_id != t.store {
            return Err(DbError::WriterFenced);
        }
        self.drain_ack(d, j, false).await?;
        if let Some(s) = i
            .groups
            .iter()
            .filter(|s| s.is_leader())
            .min_by_key(|s| (s.group == META, s.group))
        {
            self.route(
                s.group,
                &Call::Handoff {
                    group: s.group,
                    job: j.request.job,
                    revision: d.fleet.revision,
                },
            )
            .await?;
            return Err(wait("leadership transfer not yet confirmed"));
        }
        self.check_shared_store().await?;
        let p = self
            .backup
            .publisher
            .read()
            .clone()
            .ok_or_else(|| wait("publisher pending"))?;
        let grant = p.authority();
        if grant.node == t.node
            || Some(grant) != self.recovery().await?.grant
            || !self
                .net
                .peer(META)
                .is_some_and(|p| p.status().term == grant.grant.term)
        {
            return Err(wait("publisher handoff pending"));
        }
        self.verified(d, t, i, Stage::StoppedAdmission).await
    }

    pub(super) async fn permit(&self, d: &Directory, j: &Job) -> DbResult<()> {
        let i = self.node_info(d, j.request.intent.node()).await?;
        timeout(Duration::from_secs(4), self.prepare_outage(d, j, &i))
            .await
            .map_err(|_| wait("outage verification timed out"))??;
        Ok(())
    }

    pub(super) async fn maintenance_step(&self, d: &Directory, j: &Job) -> DbResult<Evidence> {
        let t = target(j)?;
        let i = self.node_info(d, t.node).await?;
        if i.instance != t.instance {
            if i.pod.map(|p| p.pvc) != t.pod.map(|p| p.pvc) || i.store_id != t.store || !i.sql_ready
            {
                return Err(wait("awaiting original volume and a new healthy process"));
            }
            return Ok(Evidence::Rejoined(
                self.verified(d, t, &i, Stage::Recovered).await?,
            ));
        }
        if j.phase == Phase::Offline {
            return Err(wait("awaiting controlled restart"));
        }
        Ok(Evidence::Prepared(self.prepare_outage(d, j, &i).await?))
    }
}

impl Cluster {
    /// Best effort for SIGTERM outside a controlled rollout. This does not
    /// authorize deleting a Pod, a vote, a volume or a backup.
    pub async fn prepare_exit(&self) {
        self.stopping
            .store(true, std::sync::atomic::Ordering::Release);
        if self
            .topology
            .load()
            .is_some_and(|d| d.fleet.retired.contains_key(&self.net.local()))
            && self.net.peers().is_empty()
        {
            // M has already revoked this process and no longer admits its RPCs.
            return;
        }
        while let Err(e) = self.drain_instance().await {
            tracing::debug!(%e,"waiting for SQL drain");
            sleep(Duration::from_millis(100)).await;
        }
        let mut peers = self.net.peers();
        peers.sort_by_key(|p| p.status().group == META);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut last_attempt: std::collections::HashMap<u64, tokio::time::Instant> =
            std::collections::HashMap::new();
        loop {
            let mut any_leader = false;
            let now = tokio::time::Instant::now();
            for p in &peers {
                let s = p.status();
                if !s.is_leader() || s.voters.len() <= 1 {
                    continue;
                }
                any_leader = true;
                if !s.serving || !s.outgoing.is_empty() || !s.learners.is_empty() {
                    continue;
                }
                if last_attempt
                    .get(&s.group)
                    .is_some_and(|t| now.duration_since(*t) < Duration::from_millis(250))
                {
                    continue;
                }
                let best = s
                    .voters
                    .iter()
                    .copied()
                    .filter(|&id| {
                        id != s.peer
                            && s.matched.get(&id).is_some_and(|i| *i >= s.committed)
                            && s.last_ack_ms.get(&id).is_some_and(|a| *a <= 1500)
                    })
                    .max_by_key(|id| s.matched.get(id).copied().unwrap_or(0));
                if let Some(id) = best {
                    last_attempt.insert(s.group, now);
                    if let Err(e) = p.transfer_if(id, &s).await {
                        tracing::warn!(%e, group = s.group, "shutdown transfer interrupted");
                    }
                }
            }
            if !any_leader || now >= deadline {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
    }
}
