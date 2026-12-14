use super::*;
use crate::coord::{ArchiveProgress, ReplicatedWal};
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, PACK_ENTRIES, PAGE, PENDING_SUFFIX};
pub(super) const MAX_PENDING: u64 = 2048;
pub(super) fn pending_path(epoch: Epoch, seq: u64) -> String {
    format!("wal/e{epoch:010}_s{seq:020}{PENDING_SUFFIX}")
}
impl EtcdKeys {
    pub(super) fn pending(&self, seq: u64) -> String {
        format!("{}/replicated/pending/{seq:020}", self.base)
    }
}
#[derive(Default)]
pub(super) struct ProposalRoute {
    cluster_id: Option<u64>,
    client: Option<Client>,
    retry_after: Option<Instant>,
}
impl EtcdMetadataBackend {
    async fn refresh_route(&self) {
        let cluster = {
            let mut r = self.proposal.lock();
            let Some(c) = r.cluster_id else {
                return;
            };
            if r.client.is_some() || r.retry_after.is_some_and(|t| t > Instant::now()) {
                return;
            }
            r.retry_after = Some(Instant::now() + Duration::from_secs(2));
            c
        };
        if let Ok(Some(cli)) =
            tokio::time::timeout(Duration::from_millis(400), self.raft_leader(cluster)).await
        {
            self.proposal.lock().client = Some(cli);
        }
    }
    async fn raft_leader(&self, cluster: u64) -> Option<Client> {
        let mut probes = stream::iter(self.cfg.endpoints.iter().cloned())
            .map(|ep| async move {
                let mut single = self.cfg.clone();
                single.endpoints = vec![ep];
                single.request_timeout_ms = 500;
                let mut cli = connect_etcd(&single).await.ok()?;
                let st = cli.status().await.ok()?;
                let h = st.header()?;
                (h.cluster_id() == cluster && st.leader() != 0 && st.leader() == h.member_id())
                    .then_some(cli)
            })
            .buffer_unordered(3);
        while let Some(p) = probes.next().await {
            if let Some(cli) = p {
                return Some(cli);
            }
        }
        None
    }
    async fn confirm_slow_proposal(
        &self,
        exp: &WalEntryRef,
        epoch: Epoch,
    ) -> Option<Result<(), ConditionalPutError>> {
        let start = tokio::time::Instant::now();
        for delay in [40, 150, 350] {
            tokio::time::sleep_until(start + Duration::from_millis(delay)).await;
            let resp = self
                .client
                .clone()
                .txn(Txn::new().and_then([
                    TxnOp::get(self.keys.meta_epoch(), None),
                    TxnOp::get(self.keys.meta_wal_log(exp.wal_seq), None),
                ]))
                .await
                .ok()?;
            if let Some(res) = known_outcome(&resp, exp, epoch) {
                return Some(res);
            }
        }
        None
    }
    async fn publish_archive_page(
        &self,
        cli: &mut Client,
        epoch: Epoch,
        refs: &[WalEntryRef],
        revs: &[i64],
    ) -> DbResult<()> {
        let mut checks = vec![Compare::value(
            self.keys.meta_epoch(),
            CompareOp::Equal,
            epoch.to_string(),
        )];
        for (e, &r) in refs.iter().zip(revs) {
            checks.push(Compare::mod_revision(
                self.keys.pending(e.wal_seq),
                CompareOp::Equal,
                r,
            ));
            checks.push(Compare::mod_revision(
                self.keys.meta_wal_log(e.wal_seq),
                CompareOp::Equal,
                r,
            ));
        }
        let mut changes = Vec::with_capacity(refs.len() + 2);
        for r in refs {
            changes.push(TxnOp::put(
                self.keys.meta_wal_log(r.wal_seq),
                enc_json(r)?.to_vec(),
                None,
            ));
        }
        let (first, end) = (refs[0].wal_seq, refs.last().unwrap());
        let last = end.wal_seq;
        let (head, mut pending) = (self.keys.meta_wal_head(), end.clone());
        pending.object_path = pending_path(end.writer_epoch, last);
        changes.push(TxnOp::txn(
            Txn::new()
                .when([Compare::value(
                    head.as_str(),
                    CompareOp::Equal,
                    enc_json(&pending)?.to_vec(),
                )])
                .and_then([TxnOp::put(head, enc_json(end)?.to_vec(), None)]),
        ));
        changes.push(TxnOp::delete(
            self.keys.pending(first),
            Some(DeleteOptions::new().with_range(self.keys.pending(last.saturating_add(1)))),
        ));
        if !cli
            .txn(Txn::new().when(checks).and_then(changes))
            .await
            .map_err(|e| map_etcd_err("publish replicated WAL archive", e))?
            .succeeded()
        {
            return Err(DbError::WriterFenced);
        }
        self.archive_cursor
            .fetch_max(last.saturating_add(1), Ordering::Release);
        Ok(())
    }
    async fn propose_wal(&self, txn: Txn) -> DbResult<etcd_client::TxnResponse> {
        let (pref, routed) = {
            let r = self.proposal.lock();
            (r.client.clone(), r.cluster_id.is_some())
        };
        if let Some(mut cli) = pref {
            return cli.txn(txn).await.map_err(|e| {
                let mut r = self.proposal.lock();
                r.client = None;
                r.retry_after = Some(Instant::now() + Duration::from_secs(2));
                map_etcd_err("commit replicated WAL", e)
            });
        }
        let (mut cli, budget) = (
            self.client.clone(),
            Duration::from_millis(self.cfg.request_timeout_ms.max(500)),
        );
        tokio::time::timeout(budget, async {
            if routed {
                for _ in 0..2 {
                    if let Ok(r) =
                        tokio::time::timeout(Duration::from_millis(300), cli.txn(txn.clone())).await
                    {
                        return r;
                    }
                }
            }
            cli.txn(txn).await
        })
        .await
        .map_err(|_| DbError::Storage("etcd WAL proposal timeout".into()))?
        .map_err(|e| map_etcd_err("commit replicated WAL", e))
    }
}
fn known_outcome(
    resp: &etcd_client::TxnResponse,
    exp: &WalEntryRef,
    epoch: Epoch,
) -> Option<Result<(), ConditionalPutError>> {
    let (cur, slot) = parse_or_else_epoch_and_kv(resp);
    if cur != epoch {
        return Some(Err(ConditionalPutError::AlreadyExists));
    }
    let canon: WalEntryRef = match dec_json(&slot?.1) {
        Ok(e) => e,
        Err(e) => return Some(Err(ConditionalPutError::Other(e))),
    };
    if canon.writer_epoch == epoch
        && canon.wal_seq == exp.wal_seq
        && canon.max_ts == exp.max_ts
        && canon.content_digest == exp.content_digest
    {
        Some(Ok(()))
    } else {
        Some(Err(ConditionalPutError::AlreadyExists))
    }
}
#[async_trait]
impl ReplicatedWal for EtcdMetadataBackend {
    fn configure_voters(
        &self,
        cfg: &simpledb_common::config::WalVoters,
        enable: bool,
    ) -> DbResult<()> {
        self.voter_config
            .set((cfg.clone(), enable))
            .map_err(|_| DbError::WriterFenced)
    }
    fn stage(&self, entry: &WalEntryRef, bytes: Bytes, epoch: Epoch) {
        if let Some(g) = self.voters.get()
            && self.can_stage(entry, &bytes)
        {
            let _ = g.stage(epoch, entry.wal_seq, bytes);
        }
    }
    async fn publish_prefix(&self, epoch: Epoch, barrier: bool) -> DbResult<()> {
        if barrier {
            self.checkpoint_voters(epoch).await
        } else {
            self.flush_voters().await
        }
    }
    async fn check_members(&self) -> DbResult<()> {
        let m = self
            .client
            .clone()
            .member_list()
            .await
            .map_err(|e| map_etcd_err("member list", e))?;
        if m.members().len() != 3 || m.members().iter().any(|x| x.is_learner()) {
            return Err(DbError::Storage(
                "replicated WAL requires exactly three voting etcd members".into(),
            ));
        }
        if let Some(h) = m.header()
            && self.voter_config.get().is_none()
        {
            self.proposal.lock().cluster_id = Some(h.cluster_id());
            self.refresh_route().await;
        }
        Ok(())
    }
    async fn replicate(
        &self,
        entry: &WalEntryRef,
        bytes: Bytes,
        epoch: Epoch,
    ) -> Result<(), ConditionalPutError> {
        if let Some(g) = self.voters.get() {
            return self.commit_direct(g, entry, bytes, epoch).await;
        }
        if bytes.len() > MAX_ENTRY_BYTES || entry.is_fence_marker {
            return self.commit_wal_segment(entry, bytes, epoch).await;
        }
        let mut r = entry.clone();
        r.content_digest = Some(crate::coord::blob_digest(&bytes));
        r.object_path = pending_path(epoch, entry.wal_seq);
        let (json, key) = (
            enc_json(&r).map_err(ConditionalPutError::Other)?.to_vec(),
            self.keys.meta_wal_log(entry.wal_seq),
        );
        let mut checks = vec![
            Compare::value(self.keys.meta_epoch(), CompareOp::Equal, epoch.to_string()),
            Compare::create_revision(key.as_str(), CompareOp::Equal, 0),
            Compare::create_revision(self.keys.pending(entry.wal_seq), CompareOp::Equal, 0),
        ];
        let oldest = self.archive_cursor.load(Ordering::Acquire);
        if entry.wal_seq > MAX_PENDING && entry.wal_seq - MAX_PENDING >= oldest {
            checks.push(
                Compare::version(self.keys.pending(oldest), CompareOp::Equal, 0)
                    .with_range(self.keys.pending(entry.wal_seq - MAX_PENDING + 1)),
            );
        }
        let txn = Txn::new()
            .when(checks)
            .and_then([
                TxnOp::put(self.keys.pending(entry.wal_seq), bytes.to_vec(), None),
                TxnOp::put(key.as_str(), json.clone(), None),
                self.wal_head_put_op(entry.wal_seq, json),
            ])
            .or_else([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(key, None),
            ]);
        let resp = tokio::select! { biased; res = self.propose_wal(txn) => res.map_err(ConditionalPutError::Other)?, Some(out) = self.confirm_slow_proposal(&r, epoch) => return out };
        if resp.succeeded() {
            return Ok(());
        }
        if let Some(out) = known_outcome(&resp, &r, epoch) {
            return out;
        }
        self.commit_wal_segment(entry, bytes, epoch).await
    }
    async fn read_pending(&self, seq: u64, path: &str) -> DbResult<Option<Bytes>> {
        let resp = self
            .client
            .clone()
            .txn(Txn::new().and_then([
                TxnOp::get(self.keys.pending(seq), None),
                TxnOp::get(self.keys.meta_wal_log(seq), None),
            ]))
            .await
            .map_err(|e| map_etcd_err("read replicated WAL", e))?;
        let ops = resp.op_responses();
        let [TxnOpResponse::Get(data), TxnOpResponse::Get(log)] = ops.as_slice() else {
            return Err(DbError::Storage("incomplete replicated WAL read".into()));
        };
        let Some(kv) = log.kvs().first() else {
            return Ok(None);
        };
        let r: WalEntryRef = dec_json(kv.value())?;
        let raw = if let Some(dk) = data.kvs().first() {
            if r.object_path != path {
                return Err(DbError::Corruption(
                    "replicated WAL reference mismatch".into(),
                ));
            }
            Bytes::copy_from_slice(dk.value())
        } else {
            let Some(b) = self.store.get_wal(&r.object_path).await? else {
                return Ok(None);
            };
            b
        };
        if r.wal_seq != seq || r.content_digest != Some(crate::coord::blob_digest(&raw)) {
            return Err(DbError::Corruption(format!(
                "replicated WAL digest mismatch at {seq}"
            )));
        }
        Ok(Some(raw))
    }
    async fn archive(&self, epoch: Epoch) -> DbResult<ArchiveProgress> {
        self.refresh_route().await;
        let (mut cli, mut cursor, indexed) = (
            self.client.clone(),
            self.archive_cursor.load(Ordering::Acquire),
            self.voters.get().map(|g| g.indexed()),
        );
        let (mut archive, mut revs, mut rev, mut pending, mut scanned_all) =
            (Archive::default(), Vec::with_capacity(PAGE), 0, 0, false);
        'pack: loop {
            let page = cli
                .get(
                    self.keys.pending(cursor),
                    Some(
                        GetOptions::new()
                            .with_range(self.keys.pending(u64::MAX))
                            .with_limit(PAGE as i64)
                            .with_revision(rev),
                    ),
                )
                .await
                .map_err(|e| map_etcd_err("scan replicated WAL", e))?;
            if rev == 0 {
                if page.kvs().is_empty() {
                    if let Some(h) = indexed {
                        self.archive_cursor
                            .fetch_max(h.saturating_add(1), Ordering::Release);
                    }
                    return Ok(ArchiveProgress::default());
                }
                rev = page
                    .header()
                    .ok_or_else(|| DbError::Storage("missing WAL snapshot revision".into()))?
                    .revision();
                pending = page.count() as usize;
            }
            for kv in page.kvs() {
                let seg = WalSegment::decode(kv.value())?;
                if kv.key() != self.keys.pending(seg.wal_seq).as_bytes() {
                    return Err(DbError::Corruption(
                        "replicated WAL sequence mismatch".into(),
                    ));
                }
                if !archive.accepts(&seg, kv.value().len()) {
                    break 'pack;
                }
                archive.push(&seg, kv.value());
                cursor = seg.wal_seq.saturating_add(1);
                revs.push(kv.mod_revision());
            }
            if !page.more() {
                scanned_all = true;
                break;
            }
            if revs.len() >= PACK_ENTRIES {
                break;
            }
        }
        let (object, body, refs) = archive.finish()?;
        self.store.put(&object, body).await?;
        for (pg, rv) in refs.chunks(PAGE).zip(revs.chunks(PAGE)) {
            self.publish_archive_page(&mut cli, epoch, pg, rv).await?;
        }
        if scanned_all && let Some(h) = indexed {
            self.archive_cursor
                .fetch_max(h.saturating_add(1), Ordering::Release);
        }
        Ok(ArchiveProgress {
            archived: refs.len(),
            remaining: pending.saturating_sub(refs.len()),
        })
    }
}
