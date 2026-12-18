use super::*;
use crate::coord::{ArchiveProgress, ReplicatedWal};
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, PACK_ENTRIES, PAGE, PENDING_SUFFIX};
use futures::stream::{self, StreamExt};
pub(super) const MAX_PENDING: u64 = 2048;
#[derive(Default)]
pub(super) struct PendingStats {
    proposal_attempts_total: AtomicU64,
    proposal_retries_total: AtomicU64,
    proposal_elapsed_us_total: AtomicU64,
    confirmation_elapsed_us_total: AtomicU64,
    proposal_slow_total: AtomicU64,
    confirmation_probes_total: AtomicU64,
    confirmation_resolved_total: AtomicU64,
    proposal_unknown_total: AtomicU64,
    pending_fallback_total: AtomicU64,
    pending_snapshot_batches: AtomicU64,
    pending_snapshot_oldest_ms: AtomicU64,
    archive_batches_total: AtomicU64,
    archive_publish_us_total: AtomicU64,
    archive_remaining: AtomicU64,
    archive_slot_wait_us_total: AtomicU64,
    archive_inflight_bytes: AtomicU64,
    archive_uploaded_bytes_total: AtomicU64,
    recovery_bytes_total: AtomicU64,
    recovery_slot_wait_us_total: AtomicU64,
    proposal_inflight_bytes: AtomicU64,
}
struct InFlightBytes<'a>(&'a AtomicU64, u64);
impl<'a> InFlightBytes<'a> {
    fn reserve(gauge: &'a AtomicU64, bytes: usize) -> Self {
        gauge.fetch_add(bytes as u64, RLX);
        Self(gauge, bytes as u64)
    }
}
impl Drop for InFlightBytes<'_> {
    fn drop(&mut self) { self.0.fetch_sub(self.1, RLX); }
}
#[derive(Default)]
pub(super) struct ProposalRoute(Option<u64>, Option<Client>, Option<Instant>);
def_fns! {
    pub(super) fn pending_path(ep: Epoch, seq: u64) -> String { format!("wal/e{ep:010}_s{seq:020}{PENDING_SUFFIX}") }
    // Only an unambiguous failed CAS can reject stale work outright. After a
    // lost response the old epoch may have committed before the new one took
    // over, and a missing slot can already have been checkpointed and pruned.
    fn known_outcome(resp: &TxnResponse, exp: &Wref, ep: Epoch, definitive_rejection: bool) -> Option<Result<(), Cpe>> {
        let (cur, slot) = parse_or_else(resp);
        if definitive_rejection && cur != ep {
            tracing::warn!(expected=ep, actual=cur, seq=exp.wal_seq, "WAL epoch condition rejected");
            return Some(Err(Cpe::AlreadyExists));
        }
        if let Some((_, raw)) = slot {
            // A malformed proof is not a reason to resend an ambiguous
            // proposal. Leave the outcome unknown until recovery can verify it.
            let Ok(canon) = dec_json::<Wref>(&raw) else {
                return Some(Err(Cpe::Other(E::CommitOutcomeUnknown(format!("unreadable WAL slot at epoch {ep} seq {}", exp.wal_seq)))));
            };
            if wal_ref_matches(&canon, exp, ep) { return Some(Ok(())); }
            tracing::warn!(expected=ep, actual=canon.writer_epoch, seq=exp.wal_seq, "WAL slot content conflict");
            return Some(Err(Cpe::AlreadyExists));
        }
        None
    }
}
impl EtcdMetadataBackend {
    def_fns! {
        async fn background_client(&self) -> R<Client> {
            let Some(session) = self.cfg.managed.as_ref().filter(|s| s.isolate_wal_io) else {
                return Ok(self.client.active());
            };
            // Members::fixed has no independent discovery (used by embedded coordinators).
            let expected = self.client.active_member().cluster;
            if expected == 0 { return Ok(self.client.active()); }
            let connections = session.background_members.get_or_try_init(|| async {
                let members = Members::connect(&self.cfg, "schema_version").await?;
                if members.active_member().cluster != expected {
                    return Err(sto("background etcd member is in another cluster"));
                }
                Ok::<_, E>(members)
            }).await?;
            Ok(connections.active())
        }
        async fn refresh_route(&self) {
            let cid = {
                let mut r = self.proposal.lock(); let c = some_or!(r.0 => return);
                ret_if!(r.1.is_some() || r.2.is_some_and(|t| t > Instant::now()), ()); r.2 = Some(Instant::now() + Duration::from_secs(2)); c
            }; if let Ok(Some(cli)) = tokio::time::timeout(ms(400), self.raft_leader(cid)).await { self.proposal.lock().1 = Some(cli); }
        }
        async fn raft_leader(&self, cid: u64) -> Option<Client> {
            let mut probes = stream::iter(self.cfg.endpoints.iter().cloned()).map(|ep| async move {
                let mut cli = connect_etcd(&Ec { endpoints: vec![ep], request_timeout_ms: 500, ..self.cfg.clone() }).await.ok()?;
                let st = cli.status().await.ok()?; let h = st.header()?;
                (h.cluster_id() == cid && st.leader() != 0 && st.leader() == h.member_id()).then_some(cli)
            }).buffer_unordered(3); while let Some(p) = probes.next().await { when!(p.is_some() => return p); }
            None
        }
        async fn confirm_slot(&self, exp: &Wref, ep: Epoch, alternate: bool, until: tokio::time::Instant) -> Option<Result<(), Cpe>> {
            let primary = self.client.active_member();
            let bounded = self.cfg.managed.as_ref().is_none_or(|s| s.bounded_probes);
            let other = (bounded && alternate).then(|| self.client.alternate(primary.id)).flatten();
            let m = other.as_ref().map_or(&primary, |(member, _)| member);
            let mut client = m.client.clone();
            let read = Txn::new().and_then([get_op(self.keys.ep()), get_op(self.keys.wl(exp.wal_seq))]);
            self.pending_stats.confirmation_probes_total.fetch_add(1, RLX);
            let started = Instant::now();
            let reply = if bounded {
                tokio::time::timeout_at(until, client.txn(read)).await.ok()
            } else {
                Some(client.txn(read).await)
            };
            self.pending_stats.confirmation_elapsed_us_total.fetch_add(started.elapsed().as_micros() as u64, RLX);
            let r = reply?.ok()?;
            if m.cluster != 0 && !r.header().is_some_and(|h| h.cluster_id() == m.cluster && h.member_id() == m.id) { return None; }
            let result = known_outcome(&r, exp, ep, false)?;
            self.pending_stats.confirmation_resolved_total.fetch_add(1, RLX);
            Some(result)
        }
        async fn confirm_slow(&self, exp: &Wref, ep: Epoch) -> Option<Result<(), Cpe>> {
            let st = tokio::time::Instant::now();
            // One slow endpoint must not consume all proof opportunities.
            for (d, end) in [(40, 150), (150, 350), (350, 600)] {
                tokio::time::sleep_until(st + ms(d)).await;
                let until = st + ms(end);
                if tokio::time::Instant::now() >= until && self.cfg.managed.as_ref().is_none_or(|s| s.bounded_probes) { continue; }
                if let Some(out) = self.confirm_slot(exp, ep, d == 150, until).await { return Some(out); }
            }
            None
        }
        async fn publish_page(&self, cli: &mut Client, ep: Epoch, refs: &[Wref], revs: &[i64]) -> R<()> {
            let (mut cmps, mut ops) = (self.cmp_ep_and_lease(ep), Vec::with_capacity(refs.len() + 2)); for (e, &r) in refs.iter().zip(revs) {
                // Within the writing epoch both keys must still share their original
                // revision. Only after a managed takeover verified the older history
                // can a restored index have a different revision. Check its full value.
                let index = if self.cfg.managed.is_some() && e.writer_epoch < ep {
                    let pending = Wref { object_path: pending_path(e.writer_epoch, e.wal_seq), ..e.clone() };
                    cmp_eq(self.keys.wl(e.wal_seq), enc_vec(&pending)?)
                } else {
                    cmp_mod(self.keys.wl(e.wal_seq), r)
                };
                cmps.extend([cmp_mod(self.keys.pend(e.wal_seq), r), index]);
                ops.push(put_op(self.keys.wl(e.wal_seq), enc_vec(e)?));
            }
            let (first, end, head) = (refs[0].wal_seq, refs.last().unwrap(), self.keys.wh());
            let pend = Wref { object_path: pending_path(end.writer_epoch, end.wal_seq), ..end.clone() };
            ops.push(TxnOp::txn(Txn::new().when([cmp_eq(head.as_str(), enc_vec(&pend)?)]).and_then([put_op(head, enc_vec(end)?)])));
            ops.push(TxnOp::delete(self.keys.pend(first), Some(DeleteOptions::new().with_range(self.keys.pend(end.wal_seq.saturating_add(1))))));
            let started = Instant::now();
            let ok = cli.txn(Txn::new().when(cmps).and_then(ops)).await.map_err(|e| map_err("publish replicated WAL archive", e))?.succeeded();
            self.pending_stats.archive_publish_us_total.fetch_add(started.elapsed().as_micros() as u64, RLX);
            if ok {
                self.pending_stats.archive_batches_total.fetch_add(refs.len() as u64, RLX);
                let _ = self.pending_stats.archive_remaining.try_update(RLX, RLX, |n| Some(n.saturating_sub(refs.len() as u64)));
            }
            bail_if!(!ok, E::WriterFenced); self.archive_cursor.fetch_max(end.wal_seq.saturating_add(1), REL); Ok(())
        }
        fn record_proposal_time(&self, started: Instant, epoch: Epoch, seq: u64, outcome: &str) {
            let us = started.elapsed().as_micros() as u64;
            self.pending_stats.proposal_elapsed_us_total.fetch_add(us, RLX);
            if us >= 100_000 {
                self.pending_stats.proposal_slow_total.fetch_add(1, RLX);
                tracing::info!(ls=%self.cfg.cell_id, epoch, seq, us, outcome, "slow WAL proposal");
            }
        }
        // A cached Raft leader can outlive its connection. Resend only this
        // exact slot CAS (same payload, term, epoch and leases), never the SQL.
        // A failed retry cannot disprove a commit by a prior attempt.
        async fn propose_wal(&self, txn: Txn, can_send: &(dyn Fn() -> bool + Sync)) -> R<(TxnResponse, bool)> {
            let (preferred, routed) = {
                let route = self.proposal.lock();
                (route.1.clone(), route.0.is_some())
            };
            let mut retried = false;
            let attempt = |retry: bool| -> R<()> {
                if retry {
                    if !can_send() { return Err(E::WriterFenced); }
                    self.pending_stats.proposal_retries_total.fetch_add(1, RLX);
                }
                self.pending_stats.proposal_attempts_total.fetch_add(1, RLX);
                Ok(())
            };
            let budget = ms(self.cfg.request_timeout_ms.max(500));
            let reply = tokio::time::timeout(budget, async {
                if let Some(mut cli) = preferred {
                    attempt(false)?;
                    if let Ok(Ok(r)) = tokio::time::timeout(ms(300), cli.txn(txn.clone())).await {
                        return Ok(r);
                    }
                    retried = true;
                    let mut route = self.proposal.lock();
                    (route.1, route.2) = (None, Some(Instant::now() + Duration::from_secs(2)));
                }
                if routed {
                    for backoff in [50, 350] {
                        attempt(retried)?;
                        // Re-read the process's responsive member after each
                        // failure. Holding a cloned client pins a dead endpoint.
                        let mut cli = self.client.active();
                        if let Ok(Ok(r)) = tokio::time::timeout(ms(300), cli.txn(txn.clone())).await {
                            return Ok(r);
                        }
                        retried = true;
                        tokio::time::sleep(ms(backoff)).await;
                    }
                }
                attempt(retried)?;
                self.client.active().txn(txn).await.map_err(|e| map_err("commit replicated WAL", e))
            }).await.map_err(|_| sto("etcd WAL proposal timeout"))?;
            reply.map(|r| (r, retried))
        }
        async fn replicate_impl(&self, e: &Wref, b: B, ep: Epoch, can_send: &(dyn Fn() -> bool + Sync)) -> Result<(), Cpe> {
            when!(self.dr_committer.get().is_some_and(|d| d.is_strict()) => return self.commit_wal_segment(e, b, ep).await);
            when!(let Some(g) = self.voters.get() => return self.commit_direct(g, e, b, ep).await);
            if b.len() > MAX_ENTRY_BYTES || e.is_fence_marker {
                self.pending_stats.pending_fallback_total.fetch_add(1, RLX);
                return self.commit_wal_segment(e, b, ep).await;
            }
            let _inflight = InFlightBytes::reserve(&self.pending_stats.proposal_inflight_bytes, b.len());
            let r = Wref { content_digest: Some(blob_digest(&b)), object_path: pending_path(ep, e.wal_seq), ..e.clone() };
            let (json, key) = (enc_vec(&r).map_err(Cpe::Other)?, self.keys.wl(e.wal_seq));
            let mut cmps = self.cmp_ep_and_lease(ep);
            cmps.extend([cmp_absent(key.as_str()), cmp_absent(self.keys.pend(e.wal_seq))]);
            let limit = self.cfg.managed.as_ref().map_or(MAX_PENDING, |s| s.max_pending_batches);
            let old = self.archive_cursor.load(ACQ); when!(e.wal_seq > limit && e.wal_seq - limit >= old =>
                cmps.push(Compare::version(self.keys.pend(old), CompareOp::Equal, 0).with_range(self.keys.pend(e.wal_seq - limit + 1))));
            let ops = [put_op(self.keys.pend(e.wal_seq), b.to_vec()), put_op(key.as_str(), json.clone()), self.wal_head_put(e.wal_seq, json)];
            let txn = Txn::new().when(cmps).and_then(ops).or_else([get_op(self.keys.ep()), get_op(key)]);
            // Keep one probe schedule alive across a failed proposal. If all
            // three probes already finished, do one final authoritative read
            // instead of restarting the entire retry train.
            let probes = self.confirm_slow(&r, ep);
            let proposal = self.propose_wal(txn, can_send);
            tokio::pin!(probes, proposal);
            let mut probes_done = false;
            let started = Instant::now();
            let response = tokio::select! { biased;
                res = &mut proposal => res,
                checked = &mut probes => {
                    if let Some(out) = checked {
                        self.record_proposal_time(started, ep, e.wal_seq, "proof");
                        return out;
                    }
                    probes_done = true;
                    proposal.await
                }
            };
            self.record_proposal_time(started, ep, e.wal_seq, if response.is_ok() { "response" } else { "error" });
            if let Ok((resp, retried)) = response {
                if resp.succeeded() { return Ok(()); }
                if let Some(out) = known_outcome(&resp, &r, ep, !retried) { return out; }
                if !retried {
                    if !can_send() { return Err(Cpe::Other(E::WriterFenced)); }
                    self.pending_stats.pending_fallback_total.fetch_add(1, RLX);
                    return self.commit_wal_segment(e, b, ep).await;
                }
            }
            let proof = async {
                if probes_done { self.confirm_slot(&r, ep, true, tokio::time::Instant::now() + ms(500)).await } else { probes.await }
            };
            if let Ok(Some(out)) = tokio::time::timeout(ms(500), proof).await { return out; }
            self.pending_stats.proposal_unknown_total.fetch_add(1, RLX);
            Err(Cpe::Other(E::CommitOutcomeUnknown(format!(
                "no authoritative WAL slot after an unconfirmed proposal at epoch {ep} seq {}", e.wal_seq
            ))))
        }
        async fn recovery_slot(&self) -> R<Option<tokio::sync::SemaphorePermit<'_>>> {
            let Some(session) = &self.cfg.managed else { return Ok(None); };
            let wait = Instant::now();
            let slot = session.recovery_slots.acquire().await.map_err(|_| sto("recovery scheduler closed"))?;
            self.pending_stats.recovery_slot_wait_us_total.fetch_add(wait.elapsed().as_micros() as u64, RLX);
            Ok(Some(slot))
        }
        async fn read_pending_impl(&self, seq: u64, path: &str) -> R<Option<B>> {
            let _permit = self.recovery_slot().await?;
            let (data, log) = get_pair(&self.background_client().await?, self.keys.pend(seq), self.keys.wl(seq), "read pending").await?;
            let r = some_or!(kv_json::<Wref>(&log)? => return Ok(None)); let raw = if let Some(dk) = data.kvs().first() {
                bail_if!(r.object_path != path, cor("replicated WAL reference mismatch")); B::copy_from_slice(dk.value())
            } else { some_or!(self.store.get_wal(&r.object_path).await? => return Ok(None)) };
            bail_if!(r.wal_seq != seq || r.content_digest != Some(blob_digest(&raw)), cor(format!("replicated WAL digest mismatch at {seq}")));
            self.pending_stats.recovery_bytes_total.fetch_add(raw.len() as u64, RLX);
            Ok(Some(raw))
        }
        async fn archive_impl(&self, ep: Epoch) -> R<ArchiveProgress> {
            // Limit concurrent object PUT + publish work after a node picks up
            // multiple LSes. No permit is shared with foreground WAL or leases.
            let wait = Instant::now();
            let _slot = match self.cfg.managed.as_ref().filter(|s| s.pace_archive) {
                Some(s) => Some(s.archive_slots.acquire().await.map_err(|_| sto("archive scheduler closed"))?),
                None => None,
            };
            self.pending_stats.archive_slot_wait_us_total.fetch_add(wait.elapsed().as_micros() as u64, RLX);
            let mut cur = self.archive_cursor.load(ACQ); let idx = if let Some(g) = self.voters.get() {
                let head = g.indexed();
                // Recovery seeds the cursor from the oldest pending key. Only
                // indexing can add more. A racing publication will be visible
                // on the next poll; never advance the cursor on this shortcut.
                ret_if!(g.epoch() == ep && cur > head, Ok(ArchiveProgress::default())); Some(head)
            } else { None }; self.refresh_route().await; let mut cli = self.background_client().await?;
            let (mut arch, mut revs, mut rev, mut pend, mut all) = (Archive::default(), Vec::with_capacity(PAGE), 0, 0, false); 'pack: loop {
                let o = GetOptions::new().with_range(self.keys.pend(u64::MAX)).with_limit(PAGE as i64).with_revision(rev);
                let page = etcd_get(&cli, self.keys.pend(cur), Some(o), "scan replicated WAL").await?; if rev == 0 {
                    self.pending_stats.pending_snapshot_batches.store(page.count().max(0) as u64, RLX);
                    self.pending_stats.archive_remaining.store(page.count().max(0) as u64, RLX);
                    if page.kvs().is_empty() {
                        self.pending_stats.pending_snapshot_oldest_ms.store(0, RLX);
                        when!(let Some(h) = idx => self.archive_cursor.fetch_max(h.saturating_add(1), REL)); return Ok(ArchiveProgress::default());
                    }
                    (rev, pend) = (page.header().ok_or_else(|| sto("missing WAL snapshot rev"))?.revision(), page.count() as usize);
                }
                for kv in page.kvs() {
                    let seg = WalSegment::decode(kv.value())?;
                    if revs.is_empty() {
                        self.pending_stats.pending_snapshot_oldest_ms.store(simpledb_common::now_unix_ms().saturating_sub(seg.commit_unix_ms), RLX);
                    }
                    bail_if!(kv.key() != self.keys.pend(seg.wal_seq).as_bytes(), cor("replicated WAL seq mismatch"));
                    if !arch.accepts(&seg, kv.value().len()) { break 'pack; }
                    arch.push(&seg, kv.value()); cur = seg.wal_seq.saturating_add(1); revs.push(kv.mod_revision());
                }
                when!(!page.more() => all = true; break); brk_if!(revs.len() >= PACK_ENTRIES);
            }
            let (obj, body, refs) = arch.finish()?;
            let inflight = InFlightBytes::reserve(&self.pending_stats.archive_inflight_bytes, body.len());
            self.store.put(&obj, body).await?;
            self.pending_stats.archive_uploaded_bytes_total.fetch_add(inflight.1, RLX);
            drop(inflight);
            if let Some(dr) = self.dr_committer.get()
                && let Err(e) = dr.commit_wal_slot(&refs, ep, 0).await
            {
                tracing::warn!("DR archived WAL commit slot failed for {}: {e:?}", dr.ls_id);
            }
            for (pg, rv) in refs.chunks(PAGE).zip(revs.chunks(PAGE)) { self.publish_page(&mut cli, ep, pg, rv).await?; }
            when!(let Some(h) = idx, all => self.archive_cursor.fetch_max(h.saturating_add(1), REL));
            Ok(ArchiveProgress { archived: refs.len(), remaining: pend.saturating_sub(refs.len()) })
        }
    }
}
#[async_trait]
impl ReplicatedWal for EtcdMetadataBackend {
    fn configure_voters(&self, cfg: &simpledb_common::config::WalVoters, en: bool) -> R<()> {
        self.voter_config.set((cfg.clone(), en)).map_err(|_| E::WriterFenced)
    }
    fn stage(&self, e: &Wref, b: B, ep: Epoch) -> bool {
        self.voters.get().filter(|_| self.can_stage(e, &b)).and_then(|g| g.stage(ep, e.wal_seq, b).ok()).unwrap_or(false)
    }
    async fn publish_prefix(&self, ep: Epoch, bar: bool) -> R<()> { if bar { self.checkpoint_voters(ep).await } else { self.flush_voters().await } }
    async fn check_members(&self) -> R<()> {
        let m = self.client.active().member_list().await.map_err(|e| map_err("member list", e))?;
        let bad = m.members().len() != 3 || m.members().iter().any(|x| x.is_learner());
        bail_if!(bad, sto("replicated WAL requires 3 voting etcd members")); if let Some(h) = m.header() && self.voter_config.get().is_none()
        { self.proposal.lock().0 = Some(h.cluster_id()); self.refresh_route().await; }
        Ok(())
    }
    async fn replicate(&self, e: &Wref, b: B, ep: Epoch) -> Result<(), Cpe> { self.replicate_impl(e, b, ep, &|| true).await }
    async fn replicate_guarded(&self, e: &Wref, b: B, ep: Epoch, can_send: &(dyn Fn() -> bool + Sync)) -> Result<(), Cpe> {
        self.replicate_impl(e, b, ep, can_send).await
    }
    fn record_metrics(&self, out: &mut crate::WalCommitMetrics) {
        out.proposal_elapsed_us_total = self.pending_stats.proposal_elapsed_us_total.load(RLX);
        out.confirmation_elapsed_us_total = self.pending_stats.confirmation_elapsed_us_total.load(RLX);
        out.proposal_slow_total = self.pending_stats.proposal_slow_total.load(RLX);
        out.proposal_attempts_total = self.pending_stats.proposal_attempts_total.load(RLX);
        out.proposal_retries_total = self.pending_stats.proposal_retries_total.load(RLX);
        out.confirmation_probes_total = self.pending_stats.confirmation_probes_total.load(RLX);
        out.confirmation_resolved_total = self.pending_stats.confirmation_resolved_total.load(RLX);
        out.proposal_unknown_total = self.pending_stats.proposal_unknown_total.load(RLX);
        out.pending_fallback_total = self.pending_stats.pending_fallback_total.load(RLX);
        out.pending_snapshot_batches = self.pending_stats.pending_snapshot_batches.load(RLX);
        out.pending_snapshot_oldest_ms = self.pending_stats.pending_snapshot_oldest_ms.load(RLX);
        out.archive_batches_total = self.pending_stats.archive_batches_total.load(RLX);
        out.archive_publish_us_total = self.pending_stats.archive_publish_us_total.load(RLX);
        out.archive_remaining = self.pending_stats.archive_remaining.load(RLX);
        out.archive_slot_wait_us_total = self.pending_stats.archive_slot_wait_us_total.load(RLX);
        out.archive_inflight_bytes = self.pending_stats.archive_inflight_bytes.load(RLX);
        out.archive_uploaded_bytes_total = self.pending_stats.archive_uploaded_bytes_total.load(RLX);
        out.recovery_bytes_total = self.pending_stats.recovery_bytes_total.load(RLX);
        out.recovery_slot_wait_us_total = self.pending_stats.recovery_slot_wait_us_total.load(RLX);
        out.proposal_inflight_bytes = self.pending_stats.proposal_inflight_bytes.load(RLX);
        out.background_io_isolated = u64::from(self.cfg.managed.as_ref().is_some_and(|s| s.background_members.initialized()));
    }
    fn archive_backlog(&self) -> (u64, u64) {
        (self.pending_stats.archive_remaining.load(RLX), self.pending_stats.pending_snapshot_oldest_ms.load(RLX))
    }
    async fn read_pending(&self, seq: u64, path: &str) -> R<Option<B>> { self.read_pending_impl(seq, path).await }
    fn supports_pending_runs(&self) -> bool {
        // Voter payloads can be larger than an etcd range reply.
        self.voter_config.get().is_none() && self.cfg.managed.as_ref().is_none_or(|s| s.pending_ranges)
    }
    async fn read_pending_run(&self, refs: &[Wref]) -> R<Option<Vec<B>>> {
        if refs.len() < 2 || refs.len() > crate::wal_archive::PENDING_PAGE || !self.supports_pending_runs()
            || refs.windows(2).any(|p| p[0].wal_seq.checked_add(1) != Some(p[1].wal_seq) || p[0].writer_epoch != p[1].writer_epoch)
        { return Ok(None); }
        let Some(end) = refs.last().unwrap().wal_seq.checked_add(1) else { return Ok(None) };
        let first = refs[0].wal_seq;
        let range = |start: String, end: String| TxnOp::get(start, Some(GetOptions::new().with_range(end).with_limit(refs.len() as i64)));
        let txn = Txn::new().and_then([
            range(self.keys.pend(first), self.keys.pend(end)),
            range(self.keys.wl(first), self.keys.wl(end)),
        ]);
        let _permit = self.recovery_slot().await?;
        let reply = etcd_txn(&self.background_client().await?, txn, "read pending WAL range").await?;
        let ops = reply.op_responses();
        let [TGet(data), TGet(index)] = ops.as_slice() else { return Err(sto("invalid WAL recovery response")); };
        if data.kvs().len() != refs.len() || index.kvs().len() != refs.len() { return Ok(None); }
        let mut out = Vec::with_capacity(refs.len());
        for ((w, payload), record) in refs.iter().zip(data.kvs()).zip(index.kvs()) {
            let current: Wref = dec_json(record.value())?;
            bail_if!(payload.key() != self.keys.pend(w.wal_seq).as_bytes() || record.key() != self.keys.wl(w.wal_seq).as_bytes()
                || current != *w || current.object_path != pending_path(w.writer_epoch, w.wal_seq)
                || current.content_digest != Some(blob_digest(payload.value())), cor("replicated WAL range identity or digest mismatch"));
            out.push(B::copy_from_slice(payload.value()));
        }
        self.pending_stats.recovery_bytes_total.fetch_add(out.iter().map(|b| b.len() as u64).sum::<u64>(), RLX);
        Ok(Some(out))
    }
    async fn archive(&self, ep: Epoch) -> R<ArchiveProgress> { self.archive_impl(ep).await }
}
