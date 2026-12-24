//! Offline verification and rolling bases use the very same replay path as DR.
//! No source process, quorum, directory listing or original disk is consulted.
use super::*;
use serde::Serialize;
use simpledb_catalog::native::recovery::RecoveryOp;
use simpledb_common::{
    config::{ObjectStoreConfig, StorageConfig},
    native::{Identity, Published},
};
use simpledb_consensus::StateMachine;
use simpledb_storage::{
    ObjectStoreClient,
    backup::{Head, Limits, Manifest, Piece, Repository},
    engine::native::DataMachine,
};
use std::collections::BTreeMap;
mod shadow;

#[derive(Serialize)]
pub struct VerifiedBase {
    pub identity: Identity,
    pub sequence: u64,
    pub round: u64,
    pub safe_ts: u64,
    pub positions: BTreeMap<u64, u64>,
    pub lsns: BTreeMap<u64, u64>,
    pub replay_bytes: u64,
    pub limits: Limits,
}
pub struct Rebuild {
    pub meta: Arc<MetaMachine>,
    pub groups: BTreeMap<u64, Arc<DataMachine>>,
    pub head: Head,
    pub manifest: Manifest,
    pub replay_bytes: u64,
}
impl Rebuild {
    fn validate(&self, m: &Manifest) -> DbResult<()> {
        let MetaReply::Recovery(restored) = self.meta.query(&MetaQuery::Recovery)? else {
            return Err(DbError::WriterFenced);
        };
        if restored.owner != self.head.owner || restored.ready.is_none() {
            return Err(crate::cor_err("unrecognized recovery owner"));
        }
        let cut = restored.closing.as_ref().map(|c| &c.cut);
        if m.round > 0
            && cut.is_none_or(|c| {
                c.at != m.pieces[&META].position
                    || c.round != m.round
                    || c.timestamp != m.safe_ts
                    || c.groups.len() != self.groups.len()
            })
        {
            return Err(crate::cor_err("unsealed metadata at recovery boundary"));
        }
        let mut outstanding = BTreeMap::new();
        for (id, g) in &self.groups {
            if m.strict.is_some() {
                let prepares = g.outstanding_prepares();
                if g.unfinished().len() != prepares.len() {
                    return Err(crate::cor_err("unfinished decision in Strict manifest"));
                }
                outstanding.extend(prepares);
            }
            let cursor = g.cursor();
            let p = &m.pieces[id];
            if cursor.lsn != p.lsn
                || cursor.activated != restored.ready
                || cursor.last_changed > p.position.index
                || cursor.round != m.round.checked_add(1).ok_or(DbError::WriterFenced)?
                || (m.strict.is_none() && !g.unfinished().is_empty())
                || cursor.timestamp >= self.head.limits.timestamp
                || cut.filter(|_| m.strict.is_none()).is_some_and(|cut| {
                    cursor
                        .sealed
                        .as_ref()
                        .is_none_or(|s| s.at != p.position || s.lsn != p.lsn || !s.covers(cut, *id))
                })
            {
                return Err(crate::cor_err(format!(
                    "incomplete recovery prefix for group {id}"
                )));
            }
        }
        if m.strict.as_ref().is_some_and(|v| v != &outstanding) {
            return Err(crate::cor_err("Strict unresolved prewrite ledger mismatch"));
        }
        Ok(())
    }
    pub fn proof(&self) -> DbResult<Published> {
        Ok(self
            .manifest
            .proof(self.head.tip.as_ref().ok_or(DbError::WriterFenced)?.digest))
    }
    pub fn report(&self) -> VerifiedBase {
        let m = &self.manifest;
        VerifiedBase {
            identity: self.head.owner.identity,
            sequence: m.sequence,
            round: m.round,
            safe_ts: m.safe_ts,
            positions: m
                .pieces
                .iter()
                .map(|(g, p)| (*g, p.position.index))
                .collect(),
            lsns: m.pieces.iter().map(|(g, p)| (*g, p.lsn)).collect(),
            replay_bytes: self.replay_bytes,
            limits: self.head.limits,
        }
    }
}
pub(super) async fn replay_at(
    spec: Arc<ClusterSpec>,
    head: Head,
    publish_view: bool,
) -> DbResult<Rebuild> {
    let cfg = ObjectStoreConfig::from_uri(&spec.dr.root).map_err(crate::sem_err)?;
    replay_from(spec, head, publish_view, ObjectStoreClient::new(&cfg)?).await
}
async fn replay_from(
    spec: Arc<ClusterSpec>,
    head: Head,
    publish_view: bool,
    store: ObjectStoreClient,
) -> DbResult<Rebuild> {
    let repo = Repository::new(spec.clone(), store.clone());
    let mut chain = repo.chain(&head).await?.into_iter();
    let base = chain
        .next()
        .ok_or_else(|| crate::cor_err("missing recovery base"))?;
    let meta = Arc::new(MetaMachine::new(spec.clone()));
    let piece = &base.pieces[&META];
    meta.restore(piece.position, &repo.get(&piece.content).await?)
        .await?;
    let mut groups = BTreeMap::new();
    for g in spec.groups().skip(1).collect::<Vec<_>>() {
        let id = g.id;
        let piece = &base.pieces[&id];
        let d = DataMachine::new(&spec, g, StorageConfig::default(), store.clone(), None).await?;
        d.restore(piece.position, &repo.get(&piece.content).await?)
            .await?;
        groups.insert(id, d);
    }
    let mut rebuilt = Rebuild {
        meta,
        groups,
        head,
        manifest: base,
        replay_bytes: 0,
    };
    rebuilt.validate(&rebuilt.manifest)?;
    rebuilt.extend(&repo, chain).await?;
    let proof = rebuilt.proof()?;
    if publish_view {
        rebuilt
            .meta
            .expose_restored(&rebuilt.head, &rebuilt.manifest)?;
    }
    for d in rebuilt.groups.values() {
        d.verify_files().await?;
        if publish_view {
            d.expose_restored(&proof)?;
        }
    }
    Ok(rebuilt)
}
impl Rebuild {
    async fn extend(
        &mut self,
        repo: &Repository,
        chain: impl IntoIterator<Item = Manifest>,
    ) -> DbResult<()> {
        for m in chain {
            let previous = &self.manifest.pieces;
            let mut windows = BTreeMap::new();
            let mut expected = BTreeMap::new();
            let round = m.log_round()?;
            for (&id, piece) in &m.pieces {
                if piece.position == previous[&id].position {
                    continue;
                }
                let machine: &dyn StateMachine = if id == META {
                    self.meta.as_ref()
                } else {
                    self.groups[&id].as_ref()
                };
                self.replay_bytes += repo
                    .replay(&m.owner, round, &previous[&id], piece, machine)
                    .await?;
                if m.strict.is_some() {
                    let w = self
                        .groups
                        .get(&id)
                        .ok_or(DbError::WriterFenced)?
                        .strict_window(previous[&id].position.index, round)?;
                    windows.insert(id, w);
                    expected.insert(id, (piece.position, piece.lsn));
                }
            }
            if let Some(open) = &m.strict {
                let selection = simpledb_storage::engine::native::strict::select(
                    &windows,
                    self.manifest.strict.as_ref(),
                )?;
                if selection.ends != expected || selection.open != *open {
                    return Err(crate::cor_err("invalid Strict dependency closure"));
                }
            }
            self.validate(&m)?;
            self.manifest = m;
        }
        Ok(())
    }

    async fn catch_up(&mut self, repo: &Repository, head: Head) -> DbResult<()> {
        if head == self.head {
            return Ok(());
        }
        let suffix = repo.descendants(&self.head, &head).await?;
        self.head = head;
        self.extend(repo, suffix).await
    }
}
pub async fn replay_archive(spec: Arc<ClusterSpec>) -> DbResult<Rebuild> {
    let cfg = ObjectStoreConfig::from_uri(&spec.dr.root).map_err(crate::sem_err)?;
    let repo = Repository::new(spec.clone(), ObjectStoreClient::new(&cfg)?);
    let (head, _) = repo.latest().await?;
    replay_at(spec, head, true).await
}
pub async fn verify_baseline(spec: Arc<ClusterSpec>) -> DbResult<VerifiedBase> {
    Ok(replay_archive(spec).await?.report())
}
impl Cluster {
    /// Use the already sealed positions, not live captures taken at different times.
    pub async fn roll_base(&self) -> DbResult<Published> {
        // Only one image can be rebuilt per publisher. Replaying the entire
        // immutable chain does not block foreground Strict publication.
        let _builder = self
            .backup
            .rebuilding
            .try_lock()
            .map_err(|_| crate::busy_err("rolling base already in progress"))?;
        let p = self
            .backup
            .publisher
            .read()
            .clone()
            .ok_or(DbError::WriterFenced)?;
        let repo = p.repo();
        let (initial, first) = repo.latest().await?;
        if initial.publisher != p.authority() {
            return Err(DbError::WriterFenced);
        }
        if first.base {
            return Ok(first.proof(initial.tip.as_ref().unwrap().digest));
        }
        let mut rebuilt =
            replay_from(self.spec.clone(), initial, false, self.data.store.clone()).await?;
        // Catch up once outside the lock as well. A busy cluster can append
        // several manifests while previous snapshots and SSTs are verified.
        let (recent, _) = repo.latest().await?;
        rebuilt.catch_up(repo, recent).await?;

        let serial = self.backup.serial.lock().await;
        let state = self.recovery().await?;
        if state.closing.is_some() || state.retirement.is_some() {
            return Err(crate::busy_err(
                "finish the active cut before rolling the base",
            ));
        }
        if state.active.as_ref().is_some_and(|a| a.strict_delta) {
            // A stream of fast publications must never starve a full base.
            // Reuse the complete seal protocol, including orphan resolution.
            self.publish_locked(true, &serial).await?;
        }
        let (head, previous) = repo.latest().await?;
        if head.publisher != p.authority() || previous.strict.is_some() {
            return Err(DbError::WriterFenced);
        }
        rebuilt.catch_up(repo, head.clone()).await?;
        if rebuilt.manifest != previous {
            return Err(DbError::WriterFenced);
        }
        let mut pieces = BTreeMap::new();
        for (&id, prior) in &previous.pieces {
            let machine: &dyn StateMachine = if id == META {
                rebuilt.meta.as_ref()
            } else {
                let data = &rebuilt.groups[&id];
                data.verify_files().await?;
                data.as_ref()
            };
            let bytes = machine
                .backup(prior.position)
                .await?
                .ok_or_else(|| crate::busy_err("recovery base above snapshot budget"))?;
            let content = p.repo().put(bytes.into()).await?;
            pieces.insert(
                id,
                Piece {
                    position: prior.position,
                    first: 0,
                    lsn: prior.lsn,
                    content,
                },
            );
        }
        let r = self.recovery().await?;
        if r.closing.is_some()
            || r.retirement.is_some()
            || r.active.as_ref() != Some(&rebuilt.proof()?)
        {
            return Err(DbError::WriterFenced);
        }
        let base = Manifest {
            strict: None,
            owner: head.owner,
            sequence: head.sequence.checked_add(1).ok_or(DbError::WriterFenced)?,
            parent: head.tip,
            base: true,
            round: previous.round,
            safe_ts: previous.safe_ts,
            pieces,
        };
        let publication = p.publish(base, r.limits).await?;
        let r = self
            .recovery_op(RecoveryOp::Accepted(Box::new(publication)))
            .await?;
        let proof = r.active.ok_or(DbError::WriterFenced)?;
        self.activate_proof(&proof).await?;
        Ok(proof)
    }
}

impl Cluster {
    /// Keep the unarchived suffix on disk. The snapshot through I is an immutable
    /// reconstruction at I. Never move the local checkpoint to a later live position.
    pub async fn compact_published(&self) -> DbResult<usize> {
        let r = self.recovery().await?;
        let base = r.baseline.ok_or(DbError::WriterFenced)?;
        let proof = r.active.ok_or(DbError::WriterFenced)?;
        if !base.base || base.owner != r.owner || base.sequence > proof.sequence {
            return Err(DbError::WriterFenced);
        }
        // Take this fence *after* loading the published base. A new learner
        // starts at a base no older than an already admitted compaction. We
        // retain its suffix until it joins the committed configuration.
        let pinned = self.directory().await?.fleet.changing().map(|m| m.group);
        let mut count = 0;
        for peer in self.net.peers() {
            let st = peer.status();
            if pinned == Some(st.group) {
                continue;
            }
            let p = base.pieces.get(&st.group).ok_or(DbError::WriterFenced)?;
            if st.snapshot >= p.position.index || st.applied < p.position.index {
                continue;
            }
            if proof
                .through
                .get(&p.position.group)
                .is_none_or(|i| *i < p.position.index)
            {
                return Err(DbError::WriterFenced);
            }
            let bytes = self.backup.repo.get(&p.content).await?;
            match peer
                .checkpoint_archived(p.position, bytes.into(), p.content.digest)
                .await
            {
                Ok(_) => count += 1,
                Err(DbError::ServerBusy(_)) => continue,
                Err(e) => return Err(e),
            }
        }
        if count > 0 {
            let journals = self.net.peers();
            tokio::task::spawn_blocking(move || {
                // INV-RAFT-3: Deduplicate by underlying Journal instance so every sharded
                // Data WAL lane (lane-0..lane-N) is purged, not just the first data peer's lane.
                let mut seen = std::collections::HashSet::new();
                for peer in journals {
                    let Some(jid) = peer.journal_id() else {
                        continue;
                    };
                    if seen.insert(jid) {
                        peer.purge_log_files()?;
                    }
                }
                Ok::<_, DbError>(())
            })
            .await
            .map_err(crate::int_err)??;
        }
        Ok(count)
    }
    pub(super) async fn checkpoint_worker(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut tick = crate::skip_interval(Duration::from_secs(5));
        loop {
            tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,_=tick.tick()=>{}}
            let work = async {
                let r = self.recovery().await?;
                let Some(b) = r.baseline else { return Ok(()) };
                let Some(active) = r.active else {
                    return Ok(());
                };
                if self.net.peer(META).is_some_and(|p| p.status().is_leader())
                    && r.closing.is_none()
                    && r.retirement.is_none()
                    && (active.sequence.saturating_sub(b.sequence) >= 64
                        || r.replay_bytes >= 64 << 20)
                {
                    self.roll_base().await?;
                }
                if b.sequence > 1 {
                    self.compact_published().await?;
                }
                Ok::<_, DbError>(())
            };
            let outcome = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,r=work=>r};
            if let Err(e) = outcome {
                tracing::debug!(%e,"archive checkpoint deferred")
            }
        }
    }
}
