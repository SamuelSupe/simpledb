//! The bootstrap manifest identifies the cluster. Only M's durable directory
//! authorizes another host, peer or new configuration.
use super::rpc::{Call, Reply, remote};
use super::*;
use parking_lot::RwLock;
use simpledb_catalog::native::{
    Directory,
    membership::{self as model, Evidence, Intent, Job, Move, Phase, Request, Resources},
};
use simpledb_consensus::{Peer, Status};
use std::collections::BTreeMap;
use uuid::Uuid;

mod balance;
mod control;
mod health;
mod maintenance;
pub(in crate::native) use maintenance::pod_identity;
mod replace;
pub use control::{Administration, Report, administer};
pub use health::{Degraded, Health};

/// Spread cold elections by the immutable bootstrap voter IDs. Replacements
/// have new IDs and are equally eligible to win through normal PreVote.
pub(super) fn initial_leaders(spec: &ClusterSpec) -> BTreeMap<u64, u64> {
    let mut counts = BTreeMap::<u64, usize>::new();
    spec.groups()
        .skip(1)
        .map(|g| {
            let first = g
                .voters
                .into_iter()
                .min_by_key(|id| counts.get(id).copied().unwrap_or(0))
                .expect("three voters");
            *counts.entry(first).or_default() += 1;
            (g.id, first)
        })
        .collect()
}

pub(super) struct Topology {
    cached: RwLock<Option<Arc<Directory>>>,
    pub(super) blocked: RwLock<Option<String>>,
    pub(super) health: RwLock<Health>,
    pub(super) local_serial: tokio::sync::Mutex<()>,
    last_transfer: parking_lot::Mutex<Option<(Uuid, tokio::time::Instant)>>,
    pub(super) restoring: RwLock<std::collections::BTreeSet<u64>>,
    pub(super) mount_errors: RwLock<BTreeMap<u64, String>>,
}
impl Topology {
    pub(super) fn new(known: Option<Directory>) -> Self {
        Self {
            cached: RwLock::new(known.map(Arc::new)),
            blocked: Default::default(),
            health: Default::default(),
            local_serial: Default::default(),
            last_transfer: Default::default(),
            restoring: Default::default(),
            mount_errors: Default::default(),
        }
    }
    pub fn load(&self) -> Option<Arc<Directory>> {
        self.cached.read().clone()
    }
    pub fn revision(&self) -> u64 {
        self.load().map_or(0, |d| d.fleet.revision)
    }
}
fn wait(msg: impl std::fmt::Display) -> DbError {
    crate::busy_err(format!("membership: {msg}"))
}
pub(super) fn install(net: &Network, d: &Directory) -> DbResult<()> {
    let mut routes = BTreeMap::new();
    for &id in d.placements.keys() {
        for (peer, node) in d.routes(id) {
            if d.fleet.invalid_peers.contains(&(id, peer)) || !d.nodes.contains_key(&node) {
                return Err(DbError::WriterFenced);
            }
            routes.insert((id, peer), node);
        }
    }
    // Once the new peer can vote it must no longer use the learner lane.
    net.set_learner(
        d.fleet
            .current
            .as_ref()
            .filter(|j| matches!(j.phase, Phase::Adding | Phase::Catching(_)))
            .and_then(Job::current)
            .map(|m| (m.group, m.to)),
    );
    net.install(d.nodes.clone(), routes);
    Ok(())
}
pub(super) async fn join_directory(spec: &ClusterSpec, net: &Network) -> DbResult<Directory> {
    let query = Call::Query(MetaQuery::Directory);
    let load = async {
        loop {
            for node in net.nodes() {
                if let Ok(Ok(Reply::Meta(MetaReply::Directory(d)))) =
                    remote(net, node, &query).await
                {
                    d.validate(spec)?;
                    let permitted = d.fleet.current.as_ref().is_some_and(|j| {
                        j.phase == Phase::Joining
                            && matches!(&j.request.intent,Intent::Join(n)
                            if n.id==net.local() && d.nodes.get(&net.local())==Some(n))
                    });
                    if !permitted {
                        return Err(DbError::WriterFenced);
                    }
                    return Ok(*d);
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(12), load)
        .await
        .map_err(|_| wait("no authorized registration, check contacts"))?
}
impl Cluster {
    pub fn accepts_sql(&self) -> bool {
        let id = self.net.local();
        !self.stopping.load(std::sync::atomic::Ordering::Acquire)
            && self.topology.load().is_some_and(|d| {
                d.nodes.contains_key(&id) && !d.fleet.quiescing(id, self.clock.instance())
            })
    }

    pub(super) async fn open_replica(
        &self,
        pool: &Pool,
        replica: Replica,
        machine: Arc<dyn simpledb_consensus::StateMachine>,
    ) -> DbResult<Peer> {
        let group = replica.group.id;
        let created = !self.volume.exists(group);
        let log = pool.journal_for(group);
        let old = log.binding(group)?;
        if old.as_ref() != Some(&replica) {
            if old.is_none() && !created {
                return Err(crate::cor_err("previously bound group missing from disk"));
            }
            if replica.learner {
                // Restore an exact, committed checkpoint before exposing the
                // endpoint. The historical ConfState may not contain a peer
                // created today. Raft rejects such a MsgSnapshot by design.
                let authorized = |d: &Directory| {
                    d.fleet.changing().is_some_and(|m| {
                        m.group == group && m.to == replica.peer && m.target == self.net.local()
                    }) && old
                        .as_ref()
                        .is_none_or(|o| d.fleet.invalid_peers.contains(&(group, o.peer)))
                };
                if !self.topology.load().is_some_and(|d| authorized(&d)) {
                    return Err(crate::cor_err("lost voting log requires a new replacement"));
                }
                let r = self.recovery().await?;
                let base = r.baseline.ok_or(DbError::WriterFenced)?;
                let proof = r.active.ok_or(DbError::WriterFenced)?;
                let piece = base.pieces.get(&group).ok_or(DbError::WriterFenced)?;
                let at = piece.position;
                if !base.base
                    || base.owner != r.owner
                    || base.sequence > proof.sequence
                    || at.group != replica.group.uuid
                    || proof.through.get(&at.group).is_none_or(|&i| i < at.index)
                {
                    return Err(DbError::WriterFenced);
                }
                let Reply::Configuration(config) =
                    self.route(group, &Call::Configuration(group, at)).await?
                else {
                    return Err(DbError::WriterFenced);
                };
                let budget = self.net.copy_budget();
                budget.charge(piece.content.bytes).await;
                let bytes = self.backup.repo.get(&piece.content).await?;
                machine.stage_learner(at, &bytes, budget).await?;
                if !authorized(&self.directory().await?) {
                    return Err(DbError::WriterFenced);
                }
                let journal = log.clone();
                let next = replica.clone();
                tokio::task::spawn_blocking(move || {
                    journal.provision(old.as_ref(), &next, at, &config, bytes.into())
                })
                .await
                .map_err(crate::int_err)??;
            } else {
                if old.is_some() {
                    return Err(DbError::WriterFenced);
                }
                restore::seed_replica(&self.backup.repo, pool, &replica, machine.as_ref()).await?;
            }
        }
        let settings = replica_settings(
            self.baseline,
            self.optimizations,
            self.spec.dr.mode,
            group,
            self.initial_leaders.get(&group).copied(),
        );
        let peer = pool.start(replica, created, machine, settings).await?;
        self.volume.bind_async(group).await?;
        Ok(peer)
    }
    async fn mount_meta(&self, peer_id: u64) -> DbResult<()> {
        let group = self.spec.groups().next().unwrap();
        let lane = self._meta_pool.as_ref().ok_or(DbError::WriterFenced)?;
        let replica = Replica {
            learner: !group.voters.contains(&peer_id),
            group: group.clone(),
            identity: self.spec.identity,
            peer: peer_id,
        };
        let peer = self.open_replica(lane, replica, self.meta.clone()).await?;
        self.net.attach(&group, peer)
    }
    pub(super) async fn boot_meta(&self) -> DbResult<()> {
        let node = self.net.local();
        let host = match self.topology.load() {
            Some(d) => d.hosts(node).get(&META).copied(),
            None => self.spec.meta.contains(&node).then_some(node),
        };
        if let Some(peer) = host {
            if self.topology.load().is_some_and(|d| {
                d.fleet
                    .changing()
                    .is_some_and(|m| m.group == META && m.to == peer)
            }) && !self
                ._meta_pool
                .as_ref()
                .ok_or(DbError::WriterFenced)?
                .journal()
                .binding(META)?
                .is_some_and(|r| r.peer == peer)
            {
                // Discover the base only after starting internal networking.
                return Ok(());
            }
            self.mount_meta(peer).await?
        }
        Ok(())
    }
    async fn reconcile_hosts(&self, d: &Directory) -> DbResult<()> {
        let wanted = d.hosts(self.net.local());
        for peer in self.net.peers() {
            let s = peer.status();
            if wanted.get(&s.group) == Some(&s.peer) {
                continue;
            }
            if !d.fleet.invalid_peers.contains(&(s.group, s.peer)) {
                return Err(DbError::WriterFenced);
            }
            if let Some(p) = self.net.detach(s.group) {
                p.shutdown().await;
                if s.group == META {
                    self.meta.unmount();
                } else {
                    self.data.unmount(s.group);
                }
            }
        }
        // Isolate a bad log. A later, independent LS must still start,
        // replicate and be visible to the repair controller.
        self.topology
            .mount_errors
            .write()
            .retain(|g, _| wanted.contains_key(g));
        let mut failure = None;
        for (group, peer) in wanted {
            if self.net.peer(group).is_some() {
                continue;
            }
            self.topology.restoring.write().insert(group);
            let result = if group == META {
                self.mount_meta(peer).await
            } else {
                self.mount(&d.placements[&group].group, peer).await
            };
            self.topology.restoring.write().remove(&group);
            match result {
                Ok(()) => {
                    self.topology.mount_errors.write().remove(&group);
                }
                Err(e) => {
                    self.topology
                        .mount_errors
                        .write()
                        .insert(group, e.to_string());
                    failure = Some(e);
                }
            }
        }
        failure.map_or(Ok(()), Err)
    }
    async fn refresh_directory(&self) -> DbResult<()> {
        let local = self.net.peer(META);
        let next = match local
            .filter(|p| p.status().leader != 0)
            .and_then(|_| self.meta.query(&MetaQuery::Directory).ok())
        {
            // An outgoing voter can retain a nonzero leader id indefinitely
            // after LeaveJoint. It cannot learn its own removal from that log.
            Some(MetaReply::Directory(d))
                if d.fleet.revision >= self.topology.revision()
                    && d.fleet.changing().is_none_or(|m| m.group != META) =>
            {
                *d
            }
            _ => self.directory().await?,
        };
        if next.fleet.revision > self.topology.revision() {
            next.validate(&self.spec)?;
            if next
                .nodes
                .get(&self.net.local())
                .is_some_and(|n| *n != self.member)
            {
                return Err(DbError::WriterFenced);
            }
            self.volume.remember_async(next.clone()).await?;
            install(&self.net, &next)?;
            self.dispatch
                .refresh(self.topology.load().as_deref(), &next);
            *self.topology.cached.write() = Some(Arc::new(next));
        }
        if let Some(d) = self.topology.load() {
            self.reconcile_hosts(&d).await?
        }
        Ok(())
    }
    pub(super) async fn watch_directory(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        if let Some(d) = self.topology.load()
            && let Err(e) = self.reconcile_hosts(&d).await
        {
            tracing::warn!(%e,"reopening local groups from cache")
        }
        let mut tick = crate::skip_interval(Duration::from_millis(150));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>return,_=tick.tick()=>{}}
            let result = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>return,r=self.refresh_directory()=>r};
            if let Err(e) = result {
                tracing::debug!(%e,"membership reconciliation pending")
            }
        }
    }
}

/// Derive per-group Raft `Settings` from cluster baseline, optimization flags, and DR mode.
///
/// Enabling the experimental `ready_read_overlap` flag on a Balanced data group intentionally
/// disables `skip_commit_sync` and `lease_read` because overlapped probes rely on commit-only
/// Ready sync barriers and explicit ReadIndex rounds.
pub(super) fn replica_settings(
    baseline: Baseline,
    optimizations: Optimizations,
    mode: simpledb_common::native::Mode,
    group: u64,
    preferred_peer: Option<u64>,
) -> Settings {
    let mut settings = baseline.settings();
    settings.trace_ready = optimizations.trace;
    settings.merge_ready = optimizations.ready && group != META;
    settings.preferred_peer = preferred_peer;
    settings.piggyback_commits = group != META && !baseline.broadcast;
    settings.ready_read_overlap = group != META
        && mode == simpledb_common::native::Mode::Balanced
        && optimizations.ready_read_overlap;
    settings.overlap_commit_hint = settings.ready_read_overlap
        && settings.piggyback_commits
        && optimizations.overlap_commit_hint;
    // Commit-only HardState advances do not require fsync (Raft §5.4.1).
    // Defer them unless ready_read_overlap or strict sync baseline is active.
    settings.skip_commit_sync = !settings.ready_read_overlap && !baseline.sync;
    // Monotonic-clock safe Leader Lease eliminates ReadIndex heartbeat RTTs on M & D.
    settings.lease_read = !baseline.read && !settings.ready_read_overlap;
    settings
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::native::Mode;

    #[test]
    fn replica_settings_disable_lease_and_skip_commit_sync_only_when_overlap_active() {
        let rec = Optimizations::recommended();
        let data_rec = replica_settings(Baseline::default(), rec, Mode::Balanced, 2, Some(1));
        assert!(data_rec.merge_ready);
        assert!(!data_rec.ready_read_overlap);
        assert!(!data_rec.overlap_commit_hint);
        assert!(data_rec.skip_commit_sync);
        assert!(data_rec.lease_read);

        let overlap =
            Optimizations::parse("point,ready,ready_read_overlap,overlap_commit_hint").unwrap();
        let data_overlap =
            replica_settings(Baseline::default(), overlap, Mode::Balanced, 2, Some(1));
        assert!(data_overlap.ready_read_overlap);
        assert!(data_overlap.overlap_commit_hint);
        assert!(!data_overlap.skip_commit_sync);
        assert!(!data_overlap.lease_read);

        // META and Strict mode never activate ready_read_overlap, preserving lease & skip_commit_sync.
        let meta_overlap =
            replica_settings(Baseline::default(), overlap, Mode::Balanced, META, None);
        assert!(!meta_overlap.ready_read_overlap);
        assert!(meta_overlap.skip_commit_sync);
        assert!(meta_overlap.lease_read);

        let strict_overlap =
            replica_settings(Baseline::default(), overlap, Mode::Strict, 2, Some(1));
        assert!(!strict_overlap.ready_read_overlap);
        assert!(strict_overlap.skip_commit_sync);
        assert!(strict_overlap.lease_read);
    }
}
