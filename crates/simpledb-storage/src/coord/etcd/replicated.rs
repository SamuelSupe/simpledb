use super::*;
use crate::coord::{ArchiveProgress, ReplicatedWal};
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, PACK_ENTRIES, PAGE, PENDING_SUFFIX};
use futures::stream::{self, StreamExt};
pub(super) const MAX_PENDING: u64 = 2048;
#[derive(Default)]
pub(super) struct ProposalRoute(Option<u64>, Option<Client>, Option<Instant>);
def_fns! {
    pub(super) fn pending_path(ep: Epoch, seq: u64) -> String { format!("wal/e{ep:010}_s{seq:020}{PENDING_SUFFIX}") }
    // Only an unambiguous failed CAS can reject stale work outright. After a
    // lost response the old epoch may have committed before the new one took
    // over, and a missing slot can already have been checkpointed and pruned.
    fn known_outcome(resp: &TxnResponse, exp: &Wref, ep: Epoch, definitive_rejection: bool) -> Option<Result<(), Cpe>> {
        let (cur, slot) = parse_or_else(resp);
        ret_if!(definitive_rejection && cur != ep, Some(Err(Cpe::AlreadyExists)));
        if let Some((_, raw)) = slot {
            let canon: Wref = ok_or!(dec_json(&raw) => |e| return Some(Err(Cpe::Other(e))));
            return Some(pick!(wal_ref_matches(&canon, exp, ep) => Ok(()) ; Err(Cpe::AlreadyExists)));
        }
        None
    }
}
impl EtcdMetadataBackend {
    def_fns! {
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
        async fn confirm_slow(&self, exp: &Wref, ep: Epoch) -> Option<Result<(), Cpe>> {
            let st = tokio::time::Instant::now(); for d in [40, 150, 350] {
                tokio::time::sleep_until(st + ms(d)).await;
                let r = self.client.active().txn(Txn::new().and_then([get_op(self.keys.ep()), get_op(self.keys.wl(exp.wal_seq))])).await.ok()?;
                when!(let Some(res) = known_outcome(&r, exp, ep, false) => return Some(res));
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
            let ok = cli.txn(Txn::new().when(cmps).and_then(ops)).await.map_err(|e| map_err("publish replicated WAL archive", e))?.succeeded();
            bail_if!(!ok, E::WriterFenced); self.archive_cursor.fetch_max(end.wal_seq.saturating_add(1), REL); Ok(())
        }
        // A cached Raft leader can outlive its connection. Resend only this
        // exact slot CAS (same payload, term, epoch and leases), never the SQL.
        // A failed retry cannot disprove a commit by a prior attempt.
        async fn propose_wal(&self, txn: Txn) -> R<(TxnResponse, bool)> {
            let (preferred, routed) = {
                let route = self.proposal.lock();
                (route.1.clone(), route.0.is_some())
            };
            let mut retried = false;
            let budget = ms(self.cfg.request_timeout_ms.max(500));
            let reply = tokio::time::timeout(budget, async {
                if let Some(mut cli) = preferred {
                    if let Ok(Ok(r)) = tokio::time::timeout(ms(300), cli.txn(txn.clone())).await {
                        return Ok(r);
                    }
                    retried = true;
                    let mut route = self.proposal.lock();
                    (route.1, route.2) = (None, Some(Instant::now() + Duration::from_secs(2)));
                }
                if routed {
                    for backoff in [50, 350] {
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
                self.client.active().txn(txn).await
            }).await.map_err(|_| sto("etcd WAL proposal timeout"))?;
            reply.map(|r| (r, retried)).map_err(|e| map_err("commit replicated WAL", e))
        }
        async fn replicate_impl(&self, e: &Wref, b: B, ep: Epoch) -> Result<(), Cpe> {
            when!(self.dr_committer.get().is_some_and(|d| d.is_strict()) => return self.commit_wal_segment(e, b, ep).await);
            when!(let Some(g) = self.voters.get() => return self.commit_direct(g, e, b, ep).await);
            when!(b.len() > MAX_ENTRY_BYTES || e.is_fence_marker => return self.commit_wal_segment(e, b, ep).await);
            let r = Wref { content_digest: Some(blob_digest(&b)), object_path: pending_path(ep, e.wal_seq), ..e.clone() };
            let (json, key) = (enc_vec(&r).map_err(Cpe::Other)?, self.keys.wl(e.wal_seq));
            let mut cmps = self.cmp_ep_and_lease(ep);
            cmps.extend([cmp_absent(key.as_str()), cmp_absent(self.keys.pend(e.wal_seq))]);
            let limit = self.cfg.managed.as_ref().map_or(MAX_PENDING, |s| s.max_pending_batches);
            let old = self.archive_cursor.load(ACQ); when!(e.wal_seq > limit && e.wal_seq - limit >= old =>
                cmps.push(Compare::version(self.keys.pend(old), CompareOp::Equal, 0).with_range(self.keys.pend(e.wal_seq - limit + 1))));
            let ops = [put_op(self.keys.pend(e.wal_seq), b.to_vec()), put_op(key.as_str(), json.clone()), self.wal_head_put(e.wal_seq, json)];
            let txn = Txn::new().when(cmps).and_then(ops).or_else([get_op(self.keys.ep()), get_op(key)]);
            let (resp, retried) = tokio::select! { biased;
                res = self.propose_wal(txn) => match res {
                    Ok(resp) => resp,
                    Err(err) => {
                        if let Some(out) = self.confirm_slow(&r, ep).await { return out; }
                        return Err(Cpe::Other(E::CommitOutcomeUnknown(format!("etcd pending WAL outcome unknown at epoch {ep} seq {}: {err}", e.wal_seq))));
                    }
                },
                Some(out) = self.confirm_slow(&r, ep) => return out,
            }; ret_if!(resp.succeeded(), Ok(()));
            when!(let Some(out) = known_outcome(&resp, &r, ep, !retried) => return out);
            if retried {
                return Err(Cpe::Other(E::CommitOutcomeUnknown(format!(
                    "no authoritative WAL slot after an unconfirmed proposal at epoch {ep} seq {}", e.wal_seq
                ))));
            }
            self.commit_wal_segment(e, b, ep).await
        }
        async fn read_pending_impl(&self, seq: u64, path: &str) -> R<Option<B>> {
            let (data, log) = get_pair(&self.client.active(), self.keys.pend(seq), self.keys.wl(seq), "read pending").await?;
            let r = some_or!(kv_json::<Wref>(&log)? => return Ok(None)); let raw = if let Some(dk) = data.kvs().first() {
                bail_if!(r.object_path != path, cor("replicated WAL reference mismatch")); B::copy_from_slice(dk.value())
            } else { some_or!(self.store.get_wal(&r.object_path).await? => return Ok(None)) };
            bail_if!(r.wal_seq != seq || r.content_digest != Some(blob_digest(&raw)), cor(format!("replicated WAL digest mismatch at {seq}")));
            Ok(Some(raw))
        }
        async fn archive_impl(&self, ep: Epoch) -> R<ArchiveProgress> {
            let mut cur = self.archive_cursor.load(ACQ); let idx = if let Some(g) = self.voters.get() {
                let head = g.indexed();
                // Recovery seeds the cursor from the oldest pending key. Only
                // indexing can add more. A racing publication will be visible
                // on the next poll; never advance the cursor on this shortcut.
                ret_if!(g.epoch() == ep && cur > head, Ok(ArchiveProgress::default())); Some(head)
            } else { None }; self.refresh_route().await; let mut cli = self.client.active();
            let (mut arch, mut revs, mut rev, mut pend, mut all) = (Archive::default(), Vec::with_capacity(PAGE), 0, 0, false); 'pack: loop {
                let o = GetOptions::new().with_range(self.keys.pend(u64::MAX)).with_limit(PAGE as i64).with_revision(rev);
                let page = self.get(self.keys.pend(cur), Some(o), "scan replicated WAL").await?; if rev == 0 {
                    if page.kvs().is_empty() {
                        when!(let Some(h) = idx => self.archive_cursor.fetch_max(h.saturating_add(1), REL)); return Ok(ArchiveProgress::default());
                    }
                    (rev, pend) = (page.header().ok_or_else(|| sto("missing WAL snapshot rev"))?.revision(), page.count() as usize);
                }
                for kv in page.kvs() {
                    let seg = WalSegment::decode(kv.value())?;
                    bail_if!(kv.key() != self.keys.pend(seg.wal_seq).as_bytes(), cor("replicated WAL seq mismatch"));
                    if !arch.accepts(&seg, kv.value().len()) { break 'pack; }
                    arch.push(&seg, kv.value()); cur = seg.wal_seq.saturating_add(1); revs.push(kv.mod_revision());
                }
                when!(!page.more() => all = true; break); brk_if!(revs.len() >= PACK_ENTRIES);
            }
            let (obj, body, refs) = arch.finish()?; self.store.put(&obj, body).await?;
            if let Some(dr) = self.dr_committer.get() {
                if let Err(e) = dr.commit_wal_slot(&refs, ep, 0).await {
                    tracing::warn!("DR archived WAL commit slot failed for {}: {e:?}", dr.ls_id);
                }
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
    async fn replicate(&self, e: &Wref, b: B, ep: Epoch) -> Result<(), Cpe> { self.replicate_impl(e, b, ep).await }
    async fn read_pending(&self, seq: u64, path: &str) -> R<Option<B>> { self.read_pending_impl(seq, path).await }
    async fn archive(&self, ep: Epoch) -> R<ArchiveProgress> { self.archive_impl(ep).await }
}
