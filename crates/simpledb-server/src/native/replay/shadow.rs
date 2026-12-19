//! Offline shadow cuts. Only a closed round has a durable lower bound on future
//! admissions today. Select that common *logical* boundary using M's Close and
//! every D's first successful Seal. A missing dependency holds the last report.
use super::*;
use sha2::{Digest, Sha256};
use simpledb_catalog::native::admission::{Query, Reply};
use simpledb_common::native::{Mode, Position};
use simpledb_consensus::Peer;
use simpledb_storage::{
    backup::{
        Cut, Lifecycle,
        archive::{ArchiveWitness, ShadowProgress},
    },
    engine::native::transaction::audit_archive,
};

fn hold() -> DbError {
    crate::busy_err("incomplete shadow cut evidence")
}

#[derive(Serialize)]
struct Report {
    proof: Published,
    safe_ts: u64,
    transactions: u64,
    progress: BTreeMap<u64, ShadowProgress>,
    witnesses: BTreeMap<u64, ArchiveWitness>,
    // Includes MVCC versions, deletes, DDL, the entire receipt and transaction
    // ledgers and SST content checksums, in addition to the live-value audit.
    image_sha256: BTreeMap<u64, String>,
}

fn bounds(m: &Manifest, prior: &Manifest, limits: Limits) -> DbResult<()> {
    // Strict prefixes explicitly carry the old time. A base has no independent
    // interval to compare. Neither is a candidate for advancing this observer.
    if m.owner.mode != Mode::Balanced
        || m.base
        || m.strict.is_some()
        || prior.strict.is_some()
        || !m.follows(prior)
        || m.safe_ts <= prior.safe_ts
        || m.safe_ts >= limits.timestamp
        || limits.id == 0
    {
        return Err(hold());
    }
    Ok(())
}

impl Rebuild {
    fn machine(&self, group: u64) -> DbResult<&dyn StateMachine> {
        if group == META {
            Ok(self.meta.as_ref())
        } else {
            Ok(self.groups.get(&group).ok_or_else(hold)?.as_ref())
        }
    }

    /// Before exposing either isolated view, require the identical sealed
    /// prefixes and no unresolved prepares, including abandoned secondaries.
    fn shadow_boundary(
        &self,
        spec: &ClusterSpec,
        prior: &Manifest,
        lanes: &BTreeMap<u64, ArchiveWitness>,
    ) -> DbResult<Cut> {
        let m = &self.manifest;
        self.validate(m)?;
        let MetaReply::Recovery(r) = self.meta.query(&MetaQuery::Recovery)? else {
            return Err(hold());
        };
        let cut = r.closing.as_ref().ok_or_else(hold)?.cut.clone();
        if r.retirement.is_some()
            || r.safe_ts != prior.safe_ts
            || r.active.as_ref() != Some(&prior.proof(m.parent.as_ref().ok_or_else(hold)?.digest))
            || cut.identity != spec.identity
        {
            return Err(hold());
        }
        let MetaReply::Directory(dir) = self.meta.query(&MetaQuery::Directory)? else {
            return Err(hold());
        };
        dir.validate(spec)?;
        if dir.version != cut.layout
            || dir.fleet.current.is_some()
            || dir.placements.len() != lanes.len()
        {
            return Err(hold());
        }
        for (&id, p) in &dir.placements {
            let w = lanes.get(&id).ok_or_else(hold)?;
            if w.from != prior.pieces[&id].position
                || w.through != m.pieces[&id].position
                || w.applied.min(w.protected) < w.through.index
                || w.config_index > w.from.index
                || w.voters.len() != p.peers.len()
                || !p.peers.keys().all(|k| w.voters.contains(k))
            {
                return Err(hold());
            }
            if id == META {
                continue;
            }
            let d = self.groups.get(&id).ok_or_else(hold)?;
            let f = d.cursor();
            if f.epoch != p.epoch
                || f.schema != cut.schema
                || f.gc > prior.safe_ts
                || f.timestamp > cut.timestamp
                || f.visible_ts > f.timestamp
                || f.staged_ddl_bytes != 0
                || f.closing.is_some()
                || !d.outstanding_prepares().is_empty()
                || f.clock.is_some_and(|g| {
                    g.identity != spec.identity
                        || g.revision > self.head.revision
                        || g.exclusive > self.head.limits.timestamp
                        || g.next_commit(f.read_floor).is_err()
                })
                || (f.clock.is_none() && f.read_floor != 0)
            {
                return Err(hold());
            }
        }
        Ok(cut)
    }

    async fn expose_candidate(&self, cut: &Cut) -> DbResult<()> {
        let proof = self.proof()?;
        // Both machines here were freshly rebuilt. These calls cannot reach
        // the serving machines, propose a command, advance HEAD or trigger GC.
        self.meta.expose_restored(&self.head, &self.manifest)?;
        let MetaReply::Admission(reply) = self.meta.query(&MetaQuery::Admission(Query::Clock))?
        else {
            return Err(hold());
        };
        let Reply::Clock(s) = *reply else {
            return Err(hold());
        };
        if s.schema != cut.schema
            || s.changing.is_some()
            || s.round != cut.round.checked_add(1).ok_or_else(hold)?
            || s.next <= cut.timestamp
            || s.next >= self.head.limits.timestamp
            || s.next_id > self.head.limits.id
            || s.guard.identity != cut.identity
            || s.guard.exclusive != self.head.limits.timestamp
            || s.guard.revision != self.head.revision
            || s.latest.is_none_or(|w| {
                w.end != s.next
                    || w.position.group != cut.at.group
                    || w.position.index >= cut.at.index
                    || w.position.term != cut.at.term
                    || w.proof.exclusive > s.guard.exclusive
                    || w.proof.identity != cut.identity
                    || w.first_id.checked_add(u64::from(w.request.ids)) != Some(s.next_id)
            })
        {
            return Err(hold());
        }
        for d in self.groups.values() {
            if d.cursor().gc != s.lower {
                return Err(hold());
            }
            d.verify_files().await?;
            d.expose_restored(&proof)?;
        }
        Ok(())
    }

    async fn compare_shadow(&self, official: &Self) -> DbResult<BTreeMap<u64, String>> {
        let mut images = BTreeMap::new();
        for (&id, piece) in &self.manifest.pieces {
            if id != META
                && self.groups[&id].audit_view().await? != official.groups[&id].audit_view().await?
            {
                return Err(crate::cor_err(format!(
                    "shadow values differ in group {id}"
                )));
            }
            let left = self
                .machine(id)?
                .backup(piece.position)
                .await?
                .ok_or_else(hold)?;
            let right = official
                .machine(id)?
                .backup(piece.position)
                .await?
                .ok_or_else(hold)?;
            if left != right {
                return Err(crate::cor_err(format!(
                    "shadow state or receipt mismatch in group {id}"
                )));
            }
            images.insert(id, hex::encode(Sha256::digest(&left)));
            tokio::task::yield_now().await;
        }
        Ok(images)
    }
}

impl Cluster {
    pub(in crate::native) async fn archive_witness(
        &self,
        peer: &Peer,
        from: Position,
        through: Position,
    ) -> DbResult<ArchiveWitness> {
        if !self.optimizations.shadow_cut || self.spec.dr.mode != Mode::Balanced {
            return Err(hold());
        }
        let f = self.local_machine(peer.status().group)?.cursor();
        self.backup
            .repo
            .journal_witness(
                peer,
                from,
                through,
                f.protected_index,
                self.net.copy_budget(),
                None,
            )
            .await
    }

    async fn shadow_lane(
        &self,
        id: u64,
        candidate: &Rebuild,
        prior: &Manifest,
        active: &Published,
    ) -> DbResult<ArchiveWitness> {
        let prev = &prior.pieces[&id];
        let piece = &candidate.manifest.pieces[&id];
        let (from, through) = (prev.position, piece.position);
        let machine = candidate.machine(id)?;
        if let Some(peer) = self.net.peer(id) {
            let protected = if id == META {
                *active.through.get(&through.group).ok_or_else(hold)?
            } else {
                self.local_machine(id)?.cursor().protected_index
            };
            return self
                .backup
                .repo
                .journal_witness(
                    &peer,
                    from,
                    through,
                    protected,
                    self.net.copy_budget(),
                    Some(machine),
                )
                .await;
        }
        // In larger clusters the M leader may not host this D. Authenticate
        // the archived records against its serving leader's local journal.
        let DataReply::ArchiveWitness(w) = self
            .read_group(id, DataRead::ArchiveWitness { from, through })
            .await?
        else {
            return Err(hold());
        };
        let m = &candidate.manifest;
        self.backup
            .repo
            .replay_witness(&m.owner, m.round, prev, piece, machine, &w)
            .await?;
        Ok(w)
    }

    async fn build_shadow(&self) -> DbResult<Report> {
        let repo = &self.backup.repo;
        let (head, m) = repo.latest().await?;
        let proof = m.proof(head.tip.as_ref().ok_or_else(hold)?.digest);
        let MetaReply::Recovery(local) = self.meta.query(&MetaQuery::Recovery)? else {
            return Err(hold());
        };
        if head.lifecycle != Lifecycle::Active
            || local.active.as_ref() != Some(&proof)
            || local.retirement.is_some()
            || m.strict.is_some()
            || m.base
        {
            return Err(hold());
        }
        let mut anchor = head.clone();
        anchor.sequence = head.sequence.checked_sub(1).ok_or_else(hold)?;
        anchor.tip = m.parent.clone();
        let mut candidate = replay_from(self.spec.clone(), anchor, false, repo.storage()).await?;
        let prior = std::mem::replace(&mut candidate.manifest, m);
        candidate.head = head.clone();
        bounds(&candidate.manifest, &prior, head.limits)?;
        let mut witnesses = BTreeMap::new();
        for &id in candidate.manifest.pieces.keys() {
            witnesses.insert(id, self.shadow_lane(id, &candidate, &prior, &proof).await?);
        }
        let cut = candidate.shadow_boundary(&self.spec, &prior, &witnesses)?;
        candidate.expose_candidate(&cut).await?;
        let audited = audit_archive(&candidate.groups, None)?;
        let official = replay_from(self.spec.clone(), head, true, repo.storage()).await?;
        if official.proof()? != proof
            || audited != audit_archive(&official.groups, None)?
            || audited.1 != 0
        {
            return Err(crate::cor_err("shadow transaction closure changed"));
        }
        let image_sha256 = candidate.compare_shadow(&official).await?;
        let progress = witnesses
            .iter()
            .map(|(&id, w)| {
                (
                    id,
                    ShadowProgress {
                        applied: w.applied,
                        uploaded: w.through.index,
                        // A later Protect may have arrived while replay was
                        // running. Report only the pinned interval here.
                        protected: w.protected.min(w.through.index),
                        safe_ts: cut.timestamp,
                        config_index: w.config_index,
                    },
                )
            })
            .collect();
        Ok(Report {
            proof,
            safe_ts: cut.timestamp,
            transactions: audited.0,
            progress,
            witnesses,
            image_sha256,
        })
    }

    /// Compare a pinned published cut to an independently rebuilt candidate.
    /// Errors retain the previous observed boundary; no proof is returned to
    /// the publisher or to a caller that can use it for a write acknowledgement.
    pub async fn verify_shadow_cut(&self) -> DbResult<u64> {
        let _one = self.backup.shadow.try_lock().map_err(|_| hold())?;
        let peer = self.net.peer(META).ok_or_else(hold)?;
        let before = peer.status();
        if !self.optimizations.shadow_cut
            || self.spec.dr.mode != Mode::Balanced
            || !before.is_leader()
        {
            return Err(hold());
        }
        let report = self.build_shadow().await?;
        let after = peer.status();
        if after.term != before.term || !after.is_leader() {
            return Err(hold());
        }
        let identity = self.spec.identity;
        let key = format!(
            "shadow/{}/{}/{}/{}/verified.json",
            identity.cluster_uuid, identity.generation, before.peer, before.term
        );
        let bytes = serde_json::to_vec(&report).map_err(crate::int_err)?;
        self.backup.repo.storage().put(&key, bytes.into()).await?;
        let mut m = self.backup.metrics.write();
        m.shadow_verified += 1;
        m.shadow_sequence = report.proof.sequence;
        m.shadow_safe_ts = report.safe_ts;
        m.shadow_transactions = report.transactions;
        m.shadow_groups = report.progress;
        Ok(m.shadow_sequence)
    }

    pub(in crate::native) async fn shadow_worker(&self, mut stop: watch::Receiver<bool>) {
        if !self.optimizations.shadow_cut || self.spec.dr.mode != Mode::Balanced {
            return;
        }
        let work = async {
            loop {
                tokio::time::sleep(Duration::from_secs(10)).await;
                if !self.net.peer(META).is_some_and(|p| p.status().is_leader()) {
                    continue;
                }
                let Ok(MetaReply::Recovery(r)) = self.meta.query(&MetaQuery::Recovery) else {
                    continue;
                };
                if r.active.as_ref().is_none_or(|p| {
                    p.round == 0 || p.sequence <= self.backup.metrics.read().shadow_sequence
                }) || r.baseline.as_ref().is_some_and(|base| {
                    r.active
                        .as_ref()
                        .is_some_and(|a| base.sequence == a.sequence)
                }) {
                    continue;
                }
                if let Err(e) = self.verify_shadow_cut().await {
                    self.backup.metrics.write().shadow_deferred += 1;
                    tracing::debug!(%e,"shadow verification deferred");
                }
            }
        };
        tokio::select! { _=crate::tls::wait_shutdown(&mut stop)=>{}, _=work=>{} }
    }
}
