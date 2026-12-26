//! Seal first, then publish immutable ranges. S3 is completely outside the
//! transition that opens the next round. Only one unpublished cut is needed.
use super::*;
use futures::{StreamExt, TryStreamExt, stream};
use simpledb_catalog::native::recovery::{Closing, Recovery, RecoveryOp};
use simpledb_common::native::{Mode, Published};
use simpledb_storage::{
    backup::{Manifest, Publication, Publisher, Seal},
    engine::native::{Action, Frontier, ResultData},
};
use std::{collections::BTreeMap, time::Instant};

fn waiting() -> DbError {
    crate::busy_err("global archive cut incomplete")
}
impl Cluster {
    fn groups(&self) -> Vec<u64> {
        self.spec.groups().skip(1).map(|g| g.id).collect()
    }
    async fn progress(&self) -> DbResult<BTreeMap<u64, Frontier>> {
        stream::iter(self.groups())
            .map(|g| async move {
                match self.read_group(g, DataRead::Progress).await? {
                    DataReply::Progress(_, f) => Ok((g, *f)),
                    _ => Err(waiting()),
                }
            })
            .buffer_unordered(16)
            .try_collect()
            .await
    }
    async fn close_round(&self, r: &Recovery, force: bool, term: u64) -> DbResult<Option<Closing>> {
        if let Some(c) = r.closing.clone() {
            return Ok(Some(c));
        }
        let root = r.active.as_ref().ok_or_else(waiting)?;
        let cursors = self.progress().await?;
        if cursors.values().any(|f| f.publication < root.sequence) {
            self.activate_proof(root).await?;
        }
        if !force
            && !cursors
                .values()
                .any(|c| c.last_business > c.protected_index)
        {
            return Ok(None);
        }
        let t = self.timestamp(Demand::default()).await?;
        if t.barrier.term != term || root.round.checked_add(1) != Some(t.round) {
            return Err(DbError::WriterFenced);
        }
        match self
            .write_meta(MetaCommand::Close {
                term,
                round: t.round,
                ts: t.first,
                retirement: None,
            })
            .await?
        {
            MetaReply::Recovery(r) => Ok(r.closing),
            _ => Err(waiting()),
        }
    }
    async fn fence_groups(&self, c: &Closing) -> DbResult<Closing> {
        if !c.seals.is_empty() {
            return Ok(c.clone());
        }
        let cut = &c.cut;
        let ids = self.groups();
        stream::iter(ids.clone())
            .map(|g| async move {
                match self.write_group(g, Action::Close(cut.clone())).await? {
                    ResultData::Progress(f)
                        if f.closing.as_ref() == Some(cut)
                            || f.sealed.as_ref().is_some_and(|s| s.covers(cut, g)) =>
                    {
                        Ok(())
                    }
                    _ => Err(waiting()),
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        // No more E prewrites can appear. Settle the union before sealing even
        // the first group, including a missing primary or a delayed secondary.
        let pending = stream::iter(ids.clone())
            .map(|g| async move {
                match self.read_group(g, DataRead::Unfinished).await? {
                    DataReply::Unfinished(v) => Ok(v),
                    _ => Err(waiting()),
                }
            })
            .buffer_unordered(16)
            .try_collect::<Vec<_>>()
            .await?;
        let jobs = pending
            .into_iter()
            .flatten()
            .filter(|s| s.plan().round <= cut.round)
            .map(|s| (s.plan().id, s))
            .collect::<BTreeMap<_, _>>();
        let job_count = jobs.len();
        stream::iter(jobs.into_values())
            .map(|s| async move {
                // Every D has fenced new starts. For `Protocol::AsyncOneRtt`, check all
                // participants so a 1-RTT committed tx always commits at `max(min_commit)`;
                // for `Protocol::Two` / `Protocol::Async`, race the coordinator by ordering
                // an abort on the primary (any prior primary commit wins).
                use simpledb_storage::engine::native::transaction::{Protocol, Status};
                let v = match s {
                    Status::Final { verdict, .. } => verdict,
                    Status::Prepared(p, _) if p.protocol == Protocol::AsyncOneRtt => {
                        self.settle_async_1rtt(&p, true).await?
                    }
                    Status::Prepared(p, w) => self.abort_with_witness(&p, Some(&w)).await?,
                };
                self.complete_secondaries(&v).await
            })
            .buffer_unordered(64)
            .try_collect::<Vec<_>>()
            .await?;
        tracing::debug!(round = cut.round, settled_jobs = job_count, "fence_groups settled");
        let seals = stream::iter(ids)
            .map(|g| async move {
                let ResultData::Progress(f) =
                    self.write_group(g, Action::Seal(cut.clone())).await?
                else {
                    return Err(waiting());
                };
                let seal = f.sealed.filter(|s| s.covers(cut, g)).ok_or_else(waiting)?;
                Ok((g, seal))
            })
            .buffer_unordered(16)
            .try_collect::<BTreeMap<u64, Seal>>()
            .await?;
        self.recovery_op(RecoveryOp::Sealed {
            round: cut.round,
            seals,
        })
        .await?
        .closing
        .ok_or_else(waiting)
    }
    async fn upload_cut(&self, p: &Publisher, r: &Recovery, c: &Closing) -> DbResult<Publication> {
        let (head, previous) = p.latest_cached().await?;
        let tip = head.tip.clone().ok_or_else(waiting)?;
        if head.publisher != p.authority() || head.owner != r.owner {
            return Err(DbError::WriterFenced);
        }
        if previous.round == c.cut.round {
            // CAS succeeded but the reply or the subsequent M acknowledgement was lost.
            let proof = previous.proof(tip.digest);
            return Ok(Publication {
                proof,
                head,
                manifest: previous,
            });
        }
        if r.active.as_ref() != Some(&previous.proof(tip.digest))
            || previous.round.checked_add(1) != Some(c.cut.round)
            || c.cut.groups.len() != c.seals.len()
        {
            return Err(DbError::WriterFenced);
        }
        let round = c.cut.round;
        let prev = &previous.pieces;
        let mut pieces = stream::iter(c.seals.clone())
            .map(|(g, seal)| async move {
                let q = DataRead::Archive {
                    owner: r.owner.clone(),
                    prior: prev[&g].clone(),
                    seal: seal.clone(),
                };
                let DataReply::Captured(piece) = self.read_group(g, q).await? else {
                    return Err(waiting());
                };
                if piece.position != seal.at || piece.lsn != seal.lsn || !seal.covers(&c.cut, g) {
                    return Err(DbError::WriterFenced);
                }
                Ok((g, piece))
            })
            .buffer_unordered(8)
            .try_collect::<BTreeMap<_, _>>()
            .await?;
        let peer = self.net.peer(META).ok_or_else(waiting)?;
        let m = p
            .repo()
            .archive(&peer, &r.owner, round, &prev[&META], c.cut.at, 0)
            .await?;
        pieces.insert(META, m);
        let manifest = Manifest {
            strict: None,
            owner: r.owner.clone(),
            sequence: previous
                .sequence
                .checked_add(1)
                .ok_or(DbError::WriterFenced)?,
            parent: Some(tip),
            round,
            safe_ts: c.cut.timestamp,
            base: false,
            pieces,
        };
        if !peer.status().is_leader() || peer.status().term != p.authority().grant.term {
            return Err(DbError::WriterFenced);
        }
        p.publish(manifest, r.limits).await
    }
    pub async fn publish_round(&self, force: bool) -> DbResult<Published> {
        self.publish_round_inner(force).await.map(|r| r.published)
    }
    async fn publish_round_inner(&self, force: bool) -> DbResult<strict::PrefixResult> {
        let guard = self.backup.serial.lock().await;
        self.publish_locked_inner(force, &guard).await
    }
    pub(super) async fn publish_locked(
        &self,
        force: bool,
        guard: &tokio::sync::MutexGuard<'_, ()>,
    ) -> DbResult<Published> {
        self.publish_locked_inner(force, guard)
            .await
            .map(|r| r.published)
    }
    async fn publish_locked_inner(
        &self,
        force: bool,
        _guard: &tokio::sync::MutexGuard<'_, ()>,
    ) -> DbResult<strict::PrefixResult> {
        let peer = self.net.peer(META).ok_or_else(waiting)?;
        let status = peer.status();
        if !status.is_leader() {
            return Err(DbError::WriterFenced);
        }
        let r = self.recovery().await?;
        let active = r.active.clone().ok_or_else(waiting)?;
        if let Some(job) = r.retirement
            && r.closing.is_none()
        {
            self.activate_proof(&active).await?;
            let (head, _) = self.backup.repo.latest().await?;
            self.backup.repo.retire(&head, job, &active).await?;
            return Ok(strict::PrefixResult {
                published: active,
                stalled_groups: Default::default(),
                pending_cut: false,
            });
        }
        let strict = self.spec.dr.mode == Mode::Strict;
        // Non-blocking causally-closed incremental archiving eliminates the
        // periodic Close -> Seal cluster-wide write freeze in Balanced mode too,
        // while preserving explicit full seals for shadow_cut, DDL, force, and retirement.
        // BUG-C1 safety: `strict::select()` trims before any unsettled `Protocol::AsyncOneRtt`
        // prepare (and `audit_archive` independently rejects any unsettled AsyncOneRtt prepare),
        // so `AsyncOneRtt` transactions are archived only once durably settled on all participants.
        let mut requested_full_cut = false;
        let incremental = strict || (!self.optimizations.shadow_cut && !force);
        if incremental && r.closing.is_none() {
            let publisher = self
                .backup
                .publisher
                .read()
                .clone()
                .filter(|p| p.authority().grant.term == status.term)
                .ok_or_else(waiting)?;
            if let Some(res) = self.strict_prefix(&r, &publisher, force).await? {
                return Ok(res);
            }
            requested_full_cut = true;
        }
        tracing::debug!(
            force,
            strict,
            requested_full_cut,
            round = active.round,
            seq = active.sequence,
            fast_batches = r.fast_batches,
            "starting fenced cut"
        );
        let started = Instant::now();
        let Some(c) = self
            .close_round(&r, force || strict || requested_full_cut, status.term)
            .await?
        else {
            return Ok(strict::PrefixResult {
                published: active,
                stalled_groups: Default::default(),
                pending_cut: false,
            });
        };
        let closed = self.fence_groups(&c).await?;
        let sealed = Instant::now();
        let p = self
            .backup
            .publisher
            .read()
            .clone()
            .filter(|p| p.authority().grant.term == status.term)
            .ok_or_else(waiting)?;
        let publication = self.upload_cut(&p, &r, &closed).await?;
        let uploaded = Instant::now();
        let head = publication.head.clone();
        let proof = self.accept_publication(publication).await?;
        {
            let mut m = self.backup.metrics.write();
            m.sealed_rounds += 1;
            m.seal_us += (sealed - started).as_micros() as u64;
            m.upload_us += (uploaded - sealed).as_micros() as u64;
            m.publish_us += uploaded.elapsed().as_micros() as u64;
        }
        if let Some(job) = r.retirement {
            self.backup.repo.retire(&head, job, &proof).await?;
        }
        Ok(strict::PrefixResult {
            published: proof,
            stalled_groups: Default::default(),
            pending_cut: false,
        })
    }
    pub(super) async fn archive_worker(self: Arc<Self>, stop: watch::Receiver<bool>) {
        // Keep CPU-bound offline recovery off the publication future. A
        // diagnostic failure must never stop the normal cut loop.
        let observer =
            (self.optimizations.shadow_cut && self.spec.dr.mode == Mode::Balanced).then(|| {
                let (node, end) = (self.clone(), stop.clone());
                tokio::spawn(async move { node.shadow_worker(end).await })
            });
        tokio::join!(
            self.publish_worker(stop.clone()),
            self.preupload_worker(stop)
        );
        if let Some(task) = observer
            && let Err(e) = task.await
        {
            tracing::warn!(%e,"shadow verifier exited");
        }
    }

    // Run where Archive will execute: the leader of each individual group.
    // Neither the publisher mutex nor a Raft read barrier is needed for a hint.
    async fn preupload_worker(&self, mut stop: watch::Receiver<bool>) {
        if !self.optimizations.preupload || self.spec.dr.mode != Mode::Balanced {
            return;
        }
        let interval = Duration::from_millis((self.spec.dr.interval_ms / 3).clamp(25, 1000));
        let work = async {
            let mut delay = interval;
            loop {
                tokio::time::sleep(delay).await;
                let mut failed = false;
                for peer in self.net.peers() {
                    let st = peer.status();
                    if !st.is_leader() || !st.serving {
                        continue;
                    }
                    let (round, publication) = if st.group == META {
                        let Ok(MetaReply::Recovery(r)) = self.meta.query(&MetaQuery::Recovery)
                        else {
                            continue;
                        };
                        let Some(p) = r.active.as_ref() else { continue };
                        if r.closing.is_some() || r.retirement.is_some() {
                            continue;
                        }
                        (p.round.saturating_add(1), p.sequence)
                    } else {
                        let Ok(local) = self.local_machine(st.group) else {
                            continue;
                        };
                        let f = local.cursor();
                        if f.closing.is_some()
                            || f.activated.is_none()
                            || f.last_business <= f.protected_index
                        {
                            continue;
                        }
                        (f.round, f.publication)
                    };
                    let start = Instant::now();
                    let result = self.backup.repo.preupload(&peer, round, publication).await;
                    self.backup.metrics.write().preupload_us += start.elapsed().as_micros() as u64;
                    match result {
                        Ok(bytes) => self.net.copy_budget().charge(bytes).await,
                        Err(e) => {
                            self.backup.metrics.write().preupload_errors += 1;
                            tracing::debug!(group=st.group,%e,"deferring speculative backup");
                            failed = true;
                            break;
                        }
                    }
                }
                delay = if failed {
                    (delay * 2).min(Duration::from_secs(3))
                } else {
                    interval
                };
            }
        };
        tokio::select! { _=crate::tls::wait_shutdown(&mut stop)=>{}, _=work=>{} }
    }

    async fn publish_worker(&self, mut stop: watch::Receiver<bool>) {
        let is_strict = self.spec.dr.mode == Mode::Strict;
        let normal = if is_strict {
            Duration::from_millis(self.spec.dr.interval_ms.clamp(1, 2))
        } else {
            Duration::from_millis(self.spec.dr.interval_ms.max(5))
        };
        let max_idle_strict = Duration::from_millis(50);
        // In Balanced mode with production-scale intervals (150ms..2000ms), adaptively
        // coalesce consecutive delta rounds under steady write traffic up to
        // 2000ms while unprotected debt stays below the debt watermark (min(max/4, 32 MiB)),
        // waking early (only when coalescing extended `delay > normal`) whenever debt
        // crosses the watermark, sealing starts, or traffic quiesces for >= 500ms.
        // Larger explicit intervals (>= 2000ms), Strict mode, and forced cuts are unaffected.
        let coalesce_balanced = !is_strict && (150..2_000).contains(&self.spec.dr.interval_ms);
        let debt_watermark = (self.spec.dr.max_unprotected_bytes / 4).clamp(4 << 20, 32 << 20);
        let max_balanced_coalesce = Duration::from_millis(
            self.spec
                .dr
                .interval_ms
                .saturating_mul(10)
                .clamp(1_000, 2_000),
        );
        let mut delay = normal;
        let mut idle_streak = 0u32;
        let mut busy_streak = 0u32;
        let mut stalled_since: BTreeMap<u64, Instant> = BTreeMap::new();
        let mut stalled_streak = 0u32;
        let mut last_seq = 0u64;
        loop {
            // In Strict mode wake immediately on write arrival (`strict_wake`) or immediately
            // re-poll when the previous round published new writes; back off up to 50ms when
            // completely idle to eliminate >95% of idle StrictWindow RPC polling storms.
            if !delay.is_zero() {
                if is_strict {
                    tokio::select! {
                        _ = crate::tls::wait_shutdown(&mut stop) => break,
                        _ = tokio::time::sleep(delay) => {},
                        _ = self.backup.strict_wake.notified() => {
                            idle_streak = 0;
                        },
                    }
                } else if coalesce_balanced && delay > normal && delay > Duration::from_millis(250) {
                    let start = tokio::time::Instant::now();
                    let deadline = start + delay;
                    let mut prev_debt = self.data.total_debt();
                    let mut quiet_ticks = 0u32;
                    let mut shutdown = false;
                    loop {
                        let now = tokio::time::Instant::now();
                        if now >= deadline {
                            break;
                        }
                        let step = (deadline - now).min(Duration::from_millis(250));
                        tokio::select! {
                            _ = crate::tls::wait_shutdown(&mut stop) => {
                                shutdown = true;
                                break;
                            }
                            _ = tokio::time::sleep(step) => {},
                        }
                        let cur_debt = self.data.total_debt();
                        if cur_debt >= debt_watermark
                            || self.local_clock().is_ok_and(|c| c.sealing)
                        {
                            break;
                        }
                        if cur_debt > 0 && cur_debt == prev_debt {
                            quiet_ticks += 1;
                            if quiet_ticks >= 2 && start.elapsed() >= normal {
                                break;
                            }
                        } else {
                            quiet_ticks = 0;
                            prev_debt = cur_debt;
                        }
                    }
                    if shutdown {
                        break;
                    }
                } else {
                    tokio::select! {
                        _ = crate::tls::wait_shutdown(&mut stop) => break,
                        _ = tokio::time::sleep(delay) => {},
                    }
                }
            } else if *stop.borrow() {
                break;
            }
            delay = normal;
            if !self.net.peer(META).is_some_and(|p| p.is_leader_fast())
                || self.local_clock().is_err()
            {
                if is_strict {
                    delay = max_idle_strict;
                }
                busy_streak = 0;
                stalled_since.clear();
                stalled_streak = 0;
                continue;
            }
            // If ANY shard makes zero incremental progress for >= 5s (e.g. a crashed
            // coordinator left an unsettled `Protocol::AsyncOneRtt` prepare at mark 0,
            // even while unrelated shards keep advancing) or unprotected debt reaches
            // the watermark while stalled, fall back once to a fenced cut so
            // `fence_groups` settles it deterministically.
            let max_stall = Duration::from_secs(5);
            let force_cut = !is_strict
                && !stalled_since.is_empty()
                && (stalled_since
                    .values()
                    .any(|since| since.elapsed() >= max_stall)
                    || self.data.total_debt() >= debt_watermark);
            if force_cut {
                tracing::debug!(
                    stalled_ms = stalled_since
                        .values()
                        .map(|s| s.elapsed().as_millis() as u64)
                        .max()
                        .unwrap_or(0),
                    stalled_groups = stalled_since.len(),
                    stalled_streak,
                    last_seq,
                    "publish_worker forcing fenced cut after bounded incremental stall"
                );
            }
            let outcome = tokio::select! {_=crate::tls::wait_shutdown(&mut stop)=>break,r=self.publish_round_inner(force_cut)=>r};
            match outcome {
                Ok(res) => {
                    let proof = res.published;
                    let advanced = proof.sequence > last_seq;
                    last_seq = proof.sequence;
                    if is_strict || res.stalled_groups.is_empty() {
                        stalled_since.clear();
                        stalled_streak = 0;
                    } else {
                        stalled_since.retain(|g, _| res.stalled_groups.contains(g));
                        let now = Instant::now();
                        for g in &res.stalled_groups {
                            stalled_since.entry(*g).or_insert(now);
                        }
                    }
                    if res.pending_cut {
                        idle_streak = 0;
                        busy_streak = 0;
                        delay = Duration::ZERO;
                    } else if is_strict && advanced {
                        idle_streak = 0;
                        delay = Duration::ZERO;
                    } else if coalesce_balanced && advanced {
                        busy_streak = busy_streak.saturating_add(1).min(8);
                        let local_debt = self.data.total_debt();
                        if busy_streak >= 2 && local_debt < debt_watermark {
                            let mult = 1u64 << (busy_streak.min(4) - 1);
                            delay = Duration::from_millis(
                                self.spec.dr.interval_ms.saturating_mul(mult),
                            )
                            .min(max_balanced_coalesce);
                        }
                    } else {
                        busy_streak = 0;
                        if !advanced && !is_strict && !stalled_since.is_empty() {
                            stalled_streak = stalled_streak.saturating_add(1).min(4);
                            let mult = 1u64 << stalled_streak.saturating_sub(1);
                            delay = Duration::from_millis(
                                self.spec.dr.interval_ms.saturating_mul(mult),
                            )
                            .min(Duration::from_secs(1));
                        }
                        if is_strict {
                            idle_streak = idle_streak.saturating_add(1).min(6);
                            delay = (normal * (1u32 << idle_streak.min(5))).min(max_idle_strict);
                        }
                    }
                    // Ensure Balanced coalescing/backoff never overshoots a stalled shard's `max_stall` bound.
                    if !is_strict
                        && let Some(oldest) = stalled_since.values().min()
                    {
                        let remaining = max_stall.saturating_sub(oldest.elapsed());
                        delay = delay.min(remaining.max(Duration::from_millis(50)));
                    }
                }
                Err(e) => {
                    busy_streak = 0;
                    if self.local_clock().is_ok_and(|s| s.sealing) {
                        delay = Duration::from_millis(20).min(normal);
                    }
                    tracing::debug!(%e,"incremental publication pending")
                }
            }
        }
    }
}
