use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use parking_lot::RwLock;
use simpledb_catalog::native::recovery::{Prepared, Recovery, RecoveryOp};
use simpledb_common::{
    native::Published,
    timestamp::{GlobalTs, TSO_MAX_PHYSICAL_MS},
};
use simpledb_storage::{
    ObjectStoreClient,
    backup::{
        Limits, Manifest, Piece, Publication, Publisher, Repository, archive::ArchiveMetrics,
    },
    engine::native::{Action, ResultData},
};
use std::collections::BTreeMap;

pub(super) struct Backup {
    pub repo: Repository,
    pub(super) publisher: RwLock<Option<Publisher>>,
    pub(super) serial: tokio::sync::Mutex<()>,
    pub(super) rebuilding: tokio::sync::Mutex<()>,
    pub(super) shadow: tokio::sync::Mutex<()>,
    pub(super) metrics: RwLock<ArchiveMetrics>,
    pub(super) strict_wake: tokio::sync::Notify,
}
impl Backup {
    pub fn new(spec: Arc<ClusterSpec>, store: ObjectStoreClient) -> Self {
        Self {
            repo: Repository::new(spec, store),
            publisher: Default::default(),
            serial: Default::default(),
            rebuilding: Default::default(),
            shadow: Default::default(),
            metrics: Default::default(),
            strict_wake: tokio::sync::Notify::new(),
        }
    }
}
fn not_ready() -> DbError {
    crate::busy_err("waiting for initial replicas and protected baseline")
}
impl Cluster {
    pub fn archive_metrics(&self) -> ArchiveMetrics {
        let repo = self.backup.repo.archive_metrics();
        ArchiveMetrics {
            staged_blocks: repo.staged_blocks,
            staged_bytes: repo.staged_bytes,
            staged_log_bytes: repo.staged_log_bytes,
            staged_through: repo.staged_through,
            reused_blocks: repo.reused_blocks,
            fallback_groups: repo.fallback_groups,
            ..self.backup.metrics.read().clone()
        }
    }

    /// A positive retirement/seal is permanent. A transient store outage on a
    /// previously active, original-volume cluster does not constitute a fence.
    /// Source isolation must be established out of band before forced DR.
    pub async fn check_sql_bootstrap(&self) -> DbResult<()> {
        let state = self.recovery().await?;
        if state.retirement.is_some() || state.active.is_none() || state.ready.is_none() {
            return Err(not_ready());
        }
        match tokio::time::timeout(Duration::from_secs(2), self.backup.repo.read_head()).await {
            Ok(Ok(Some((h, _))))
                if h.owner == state.owner
                    && h.lifecycle == simpledb_storage::backup::Lifecycle::Active
                    && h.tip.is_some() =>
            {
                Ok(())
            }
            Ok(Ok(_)) => Err(DbError::WriterFenced),
            Ok(Err(e @ DbError::Corruption(_))) => Err(e),
            Ok(Err(_)) | Err(_) => Ok(()),
        }
    }
    pub(crate) fn publication_updates(&self) -> watch::Receiver<u64> {
        self.meta.publications()
    }
    pub(crate) fn wake_strict_publisher(&self) {
        if self.spec.dr.mode == simpledb_common::native::Mode::Strict {
            self.backup.strict_wake.notify_one();
        }
    }
    pub async fn recovery(&self) -> DbResult<Recovery> {
        match self.read_meta(MetaQuery::Recovery).await? {
            MetaReply::Recovery(r) => Ok(*r),
            _ => Err(not_ready()),
        }
    }
    pub(super) async fn recovery_op(&self, cmd: RecoveryOp) -> DbResult<Recovery> {
        match self.write_meta(MetaCommand::Recovery(cmd)).await? {
            MetaReply::Recovery(r) => Ok(*r),
            _ => Err(not_ready()),
        }
    }
    async fn initial_voters(self: &Arc<Self>) -> DbResult<BTreeMap<u64, Prepared>> {
        let ids = self
            .spec
            .groups()
            .flat_map(|g| g.voters)
            .collect::<std::collections::BTreeSet<_>>();
        let c = self.clone();
        let infos = stream::iter(ids)
            .map(move |id| {
                let c = c.clone();
                async move {
                    let info = if id == c.net.local() {
                        c.info()
                    } else {
                        inspect(&c.net, id).await?
                    };
                    if info.node != id || info.identity != c.spec.identity {
                        return Err(DbError::WriterFenced);
                    }
                    Ok::<_, DbError>((id, info))
                }
            })
            .buffer_unordered(8)
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        let mut prepared = BTreeMap::new();
        for g in self.spec.groups().collect::<Vec<_>>() {
            let mut proof = None;
            let mut applied = BTreeMap::new();
            for &id in &g.voters {
                let info = &infos[&id];
                let status = info
                    .groups
                    .iter()
                    .find(|s| s.group == g.id && s.peer == id && s.fault.is_none())
                    .ok_or_else(not_ready)?;
                if status.leader == 0
                    || status.voters.len() != g.voters.len()
                    || !status.outgoing.is_empty()
                    || !g.voters.iter().all(|v| status.voters.contains(v))
                {
                    return Err(not_ready());
                }
                let at = if g.id == META {
                    if !info.meta_initialized {
                        return Err(not_ready());
                    }
                    self.directory().await?.initialized
                } else {
                    info.streams
                        .get(&g.id)
                        .and_then(|f| f.initialized)
                        .ok_or_else(not_ready)?
                };
                if proof.is_some_and(|p| p != at) || at.index > status.applied {
                    return Err(not_ready());
                }
                proof = Some(at);
                applied.insert(id, status.applied);
            }
            prepared.insert(
                g.id,
                Prepared {
                    position: proof.ok_or_else(not_ready)?,
                    applied,
                },
            );
        }
        Ok(prepared)
    }

    async fn first_base(self: &Arc<Self>, p: &Publisher, r: &Recovery) -> DbResult<Publication> {
        let decision = r.ready.ok_or_else(not_ready)?;
        let data = self.spec.groups().skip(1).map(|g| g.id).collect::<Vec<_>>();
        let c = self.clone();
        let mut pieces = stream::iter(data)
            .map(move |id| {
                let c = c.clone();
                async move {
                    let DataReply::Progress(_, f) = c.read_group(id, DataRead::Progress).await?
                    else {
                        return Err(not_ready());
                    };
                    if f.lsn != 0 && c.spec.identity.generation == 1 {
                        return Err(crate::cor_err("nonempty group before initial baseline"));
                    }
                    if f.activated != Some(decision) {
                        c.write_group(id, Action::Activate { decision }).await?;
                    }
                    let DataReply::Captured(piece) = c.read_group(id, DataRead::Capture).await?
                    else {
                        return Err(not_ready());
                    };
                    if piece.lsn != f.lsn {
                        return Err(not_ready());
                    }
                    Ok::<_, DbError>((id, piece))
                }
            })
            .buffer_unordered(4)
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        let peer = self.net.peer(META).ok_or_else(not_ready)?;
        let snap = peer.capture().await?;
        let content = p.repo().put(snap.result.into()).await?;
        pieces.insert(
            META,
            Piece {
                position: snap.position,
                content,
                first: 0,
                lsn: 0,
            },
        );
        let base = Manifest {
            strict: None,
            owner: r.owner.clone(),
            sequence: 1,
            parent: None,
            round: 0,
            safe_ts: 0,
            base: true,
            pieces,
        };
        let next = simpledb_common::now_unix_ms()
            .checked_add(3_600_000)
            .filter(|n| *n < TSO_MAX_PHYSICAL_MS)
            .ok_or_else(|| crate::sem_err("initial TSO horizon overflow"))?;
        let limits = Limits {
            timestamp: GlobalTs::compose(next, 0).0.max(
                r.limits
                    .timestamp
                    .checked_add(3_600_000 << 18)
                    .ok_or_else(not_ready)?,
            ),
            id: r.limits.id.checked_add(1 << 20).ok_or_else(not_ready)?,
        };
        p.publish(base, limits).await
    }
    pub(super) async fn activate_proof(&self, proof: &Published) -> DbResult<()> {
        self.protect_groups(proof, false).await
    }

    pub(super) async fn protect_groups(&self, proof: &Published, new_seal: bool) -> DbResult<()> {
        self.protect_groups_for(proof, new_seal, None).await
    }

    pub(super) async fn protect_groups_for(
        &self,
        proof: &Published,
        new_seal: bool,
        dirty_groups: Option<&std::collections::BTreeSet<u64>>,
    ) -> DbResult<()> {
        let targets = self
            .spec
            .groups()
            .skip(1)
            .filter(|g| dirty_groups.is_none_or(|dirty| dirty.contains(&g.id)))
            .collect::<Vec<_>>();
        stream::iter(targets)
            .map(|g| async move {
                let through = *proof.through.get(&g.uuid).ok_or(DbError::WriterFenced)?;
                // A newly sealed full cut advances every group, and a strict
                // delta's dirty set only contains shards whose `through` advanced.
                if !new_seal && dirty_groups.is_none() {
                    let DataReply::Progress(_, state) =
                        self.read_group(g.id, DataRead::Progress).await?
                    else {
                        return Err(not_ready());
                    };
                    if state.protected_index >= through
                        && (proof.strict_delta || state.publication >= proof.sequence)
                    {
                        return Ok(());
                    }
                }
                match self
                    .write_group(g.id, Action::Protect(proof.clone()))
                    .await?
                {
                    ResultData::Progress(f)
                        if f.protected_index == through && f.publication == proof.sequence =>
                    {
                        Ok(())
                    }
                    _ => Err(DbError::WriterFenced),
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        Ok(())
    }
    async fn bootstrap_backup(self: &Arc<Self>, term: u64) -> DbResult<Publisher> {
        let mut r = self.recovery().await?;
        let node = self.net.local();
        if r.grant
            .is_none_or(|g| g.grant.term != term || g.node != node)
        {
            r = self.recovery_op(RecoveryOp::Grant { node, term }).await?;
        }
        let grant = r.grant.ok_or_else(not_ready)?;
        if grant.node != node || grant.grant.term != term {
            return Err(DbError::WriterFenced);
        }
        let p = Publisher::open(
            self.backup.repo.clone(),
            r.owner.clone(),
            grant,
            r.active.is_none(),
        )
        .await?;
        if r.ready.is_none() {
            let groups = self.initial_voters().await?;
            r = self.recovery_op(RecoveryOp::Ready { groups }).await?;
        }
        let (head, _) = p.repo().read_head().await?.ok_or_else(not_ready)?;
        if head.publisher != grant
            || head.revision < r.revision
            || (head.tip.is_some() && head.limits.merge(r.limits) != head.limits)
        {
            return Err(DbError::WriterFenced);
        }
        let publication = if head.tip.is_none() && r.active.is_none() {
            self.first_base(&p, &r).await?
        } else {
            let (head, manifest) = p.repo().latest().await?;
            let proof = manifest.proof(head.tip.as_ref().unwrap().digest);
            Publication {
                head,
                manifest,
                proof,
            }
        };
        if r.active.is_none() && self.spec.identity.generation > 1 {
            let restored = replay_archive(self.spec.clone()).await?;
            if restored.proof()? != publication.proof || restored.head != publication.head {
                return Err(DbError::WriterFenced);
            }
        }
        if r.active.as_ref() != Some(&publication.proof) || r.limits != publication.head.limits {
            r = self
                .recovery_op(RecoveryOp::Accepted(Box::new(publication)))
                .await?;
        }
        self.activate_proof(r.active.as_ref().ok_or_else(not_ready)?)
            .await?;
        Ok(p)
    }

    async fn extend_limits(&self, p: &Publisher) -> DbResult<()> {
        let s = self.local_clock()?;
        if s.retiring {
            return Ok(());
        }
        let r = match self.meta.query(&MetaQuery::Recovery)? {
            MetaReply::Recovery(r) => r,
            _ => return Err(not_ready()),
        };
        let now = s
            .next
            .max(GlobalTs::compose(simpledb_common::now_unix_ms(), 0).0);
        if r.limits.timestamp.saturating_sub(now) > (300_000 << 18)
            && r.limits.id.saturating_sub(s.next_id) > (1 << 16)
        {
            return Ok(());
        }
        let limits = Limits {
            timestamp: now
                .checked_add(3_600_000 << 18)
                .ok_or_else(not_ready)?
                .max(r.limits.timestamp),
            id: s
                .next_id
                .checked_add(1 << 20)
                .ok_or_else(not_ready)?
                .max(r.limits.id),
        };
        let head = p.reserve(limits).await?;
        self.recovery_op(RecoveryOp::Extended {
            publisher: head.publisher,
            revision: head.revision,
            limits: head.limits,
        })
        .await?;
        Ok(())
    }
    pub(super) async fn backup_worker(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut delay = Duration::from_millis(200);
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,_=tokio::time::sleep(delay)=>{}}
            let Some(s) = self
                .net
                .peer(META)
                .map(|p| p.status())
                .filter(|s| s.is_leader())
            else {
                *self.backup.publisher.write() = None;
                delay = Duration::from_millis(200);
                continue;
            };
            let publisher = self.backup.publisher.read().clone();
            if let Some(p) = publisher.filter(|p| p.authority().grant.term == s.term) {
                if let Err(e) = self.extend_limits(&p).await {
                    tracing::warn!(%e,"clock reservation not extended");
                }
                continue;
            }
            let outcome = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,r=self.bootstrap_backup(s.term)=>r};
            match outcome {
                Ok(p) => {
                    *self.backup.publisher.write() = Some(p);
                    delay = Duration::from_millis(200);
                }
                Err(e) => {
                    tracing::warn!(%e,"recovery publication unavailable");
                    delay = (delay * 2).min(Duration::from_secs(3));
                }
            }
        }
    }
}
