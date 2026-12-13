use super::*;
use crate::coord::{ArchiveProgress, ReplicatedWal};
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, PACK_ENTRIES, PAGE, PENDING_SUFFIX};

pub(super) const MAX_PENDING: u64 = 2048;

pub(super) fn pending_path(epoch: Epoch, seq: u64) -> String {
    format!("wal/e{epoch:010}_s{seq:020}{PENDING_SUFFIX}")
}

impl EtcdKeys {
    pub(super) fn pending(&self, seq: u64) -> String {
        // Keep payloads out of the metadata watch stream.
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
    // Sending successive proposals through different followers adds a forwarding
    // hop and can reverse them. Only use a configured endpoint that reports
    // itself as leader of the verified cluster. This is a routing hint only.
    async fn refresh_route(&self) {
        let cluster = {
            let mut route = self.proposal.lock();
            let Some(cluster) = route.cluster_id else {
                return;
            };
            if route.client.is_some() || route.retry_after.is_some_and(|t| t > Instant::now()) {
                return;
            }
            route.retry_after = Some(Instant::now() + Duration::from_secs(2));
            cluster
        };
        if let Ok(Some(client)) =
            tokio::time::timeout(Duration::from_millis(400), self.raft_leader(cluster)).await
        {
            self.proposal.lock().client = Some(client);
        }
    }

    async fn raft_leader(&self, cluster: u64) -> Option<Client> {
        let mut probes = stream::iter(self.cfg.endpoints.iter().cloned())
            .map(|endpoint| async move {
                let mut single = self.cfg.clone();
                single.endpoints = vec![endpoint];
                single.request_timeout_ms = 500;
                let mut client = connect_etcd(&single).await.ok()?;
                let status = client.status().await.ok()?;
                let h = status.header()?;
                (h.cluster_id() == cluster
                    && status.leader() != 0
                    && status.leader() == h.member_id())
                .then_some((h.member_id(), client))
            })
            .buffer_unordered(3);
        while let Some(probe) = probes.next().await {
            if let Some((member, client)) = probe {
                tracing::debug!(target: "simpledb_wal_timing", member, "wal_raft_leader");
                return Some(client);
            }
        }
        None
    }

    // A slow proposal can be durable long before its original gRPC stream
    // replies. Reconcile from a separate linearizable read. Never release the
    // ordered slot on a missing key, a stale epoch or a transport error.
    async fn confirm_slow_proposal(
        &self,
        expected: &WalEntryRef,
        epoch: Epoch,
    ) -> Option<Result<(), ConditionalPutError>> {
        let start = tokio::time::Instant::now();
        for delay in [40, 150, 350] {
            tokio::time::sleep_until(start + Duration::from_millis(delay)).await;
            let read = Txn::new().and_then([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(self.keys.meta_wal_log(expected.wal_seq), None),
            ]);
            let response = self.client.clone().txn(read).await.ok()?;
            if let Some(result) = known_outcome(&response, expected, epoch) {
                return Some(result);
            }
        }
        None
    }

    // Each index page is independently recoverable. An interruption after a
    // successful page leaves later frames in the replicated pending prefix.
    async fn publish_archive_page(
        &self,
        client: &mut Client,
        epoch: Epoch,
        refs: &[WalEntryRef],
        revisions: &[i64],
    ) -> DbResult<()> {
        let mut checks = vec![Compare::value(
            self.keys.meta_epoch(),
            CompareOp::Equal,
            epoch.to_string(),
        )];
        for (entry, &revision) in refs.iter().zip(revisions) {
            // The proposal created the payload and its index atomically.
            checks.push(Compare::mod_revision(
                self.keys.pending(entry.wal_seq),
                CompareOp::Equal,
                revision,
            ));
            checks.push(Compare::mod_revision(
                self.keys.meta_wal_log(entry.wal_seq),
                CompareOp::Equal,
                revision,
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
        let first = refs[0].wal_seq;
        let end = refs.last().unwrap();
        let last = end.wal_seq;
        // One voter index transaction can cross an archive page boundary.
        // All those slots share the head's revision, but only the actual
        // tail may replace its pending reference with the packed reference.
        let head = self.keys.meta_wal_head();
        let mut pending = end.clone();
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
        let result = client
            .txn(Txn::new().when(checks).and_then(changes))
            .await
            .map_err(|e| map_etcd_err("publish replicated WAL archive", e))?;
        // Never delete on an ambiguous result. Orphan packs expire with their
        // last sequence under the same checkpoint and age rules as ordinary WAL.
        if !result.succeeded() {
            return Err(DbError::WriterFenced);
        }
        // A single sequencer appends increasing WAL numbers. Once the oldest
        // pending prefix is atomically archived, it cannot acquire new entries.
        // A new backend starts at zero, including after an ambiguous RPC.
        self.archive_cursor
            .fetch_max(last.saturating_add(1), Ordering::Release);
        Ok(())
    }

    async fn propose_wal(&self, txn: Txn) -> DbResult<(bool, etcd_client::TxnResponse)> {
        let (preferred, routed) = {
            let route = self.proposal.lock();
            (route.client.clone(), route.cluster_id.is_some())
        };
        if let Some(mut client) = preferred {
            return match client.txn(txn).await {
                Ok(response) => Ok((true, response)),
                Err(e) => {
                    let mut route = self.proposal.lock();
                    route.client = None;
                    route.retry_after = Some(Instant::now() + Duration::from_secs(2));
                    tracing::warn!(
                        "WAL proposal endpoint lost, retrying via configured etcd endpoints"
                    );
                    Err(map_etcd_err("commit replicated WAL", e))
                }
            };
        }
        let mut client = self.client.clone();
        let budget = Duration::from_millis(self.cfg.request_timeout_ms.max(500));
        // After an election one channel can still be waiting on the old
        // leader. Retry the same create-only transaction within the existing
        // budget. The caller validates the canonical slot on a lost response.
        let result = tokio::time::timeout(budget, async {
            if routed {
                for _ in 0..2 {
                    match tokio::time::timeout(Duration::from_millis(300), client.txn(txn.clone()))
                        .await
                    {
                        Ok(response) => return response,
                        Err(_) => tracing::debug!(target: "simpledb_wal_timing", "wal_pool_retry"),
                    }
                }
            }
            client.txn(txn).await
        })
        .await
        .map_err(|_| DbError::Storage("etcd WAL proposal timeout".into()))?;
        result
            .map(|response| (false, response))
            .map_err(|e| map_etcd_err("commit replicated WAL", e))
    }
}

// The same receipt proves a lost response before and after the archive
// switch. The path changes during archival, the sequence and digest do not.
fn known_outcome(
    response: &etcd_client::TxnResponse,
    expected: &WalEntryRef,
    epoch: Epoch,
) -> Option<Result<(), ConditionalPutError>> {
    let (current, slot) = parse_or_else_epoch_and_kv(response);
    if current != epoch {
        return Some(Err(ConditionalPutError::AlreadyExists));
    }
    let (_, value) = slot?;
    let canonical: WalEntryRef = match dec_json(&value) {
        Ok(entry) => entry,
        Err(e) => return Some(Err(ConditionalPutError::Other(e))),
    };
    if canonical.writer_epoch == epoch
        && canonical.wal_seq == expected.wal_seq
        && canonical.max_ts == expected.max_ts
        && canonical.content_digest == expected.content_digest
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
        if let Some(group) = self.voters.get()
            && self.can_stage(entry, &bytes)
        {
            // The ordered committer retries a full queue and checks identity.
            let _ = group.stage(epoch, entry.wal_seq, bytes);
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
        let members = self
            .client
            .clone()
            .member_list()
            .await
            .map_err(|e| map_etcd_err("member list", e))?;
        if members.members().len() != 3 || members.members().iter().any(|m| m.is_learner()) {
            return Err(DbError::Storage(
                "replicated WAL requires exactly three voting etcd members".into(),
            ));
        }
        if let Some(h) = members.header() {
            if self.voter_config.get().is_some() {
                return Ok(());
            }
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
        if let Some(group) = self.voters.get() {
            return self.commit_direct(group, entry, bytes, epoch).await;
        }
        if bytes.len() > MAX_ENTRY_BYTES || entry.is_fence_marker {
            return self.commit_wal_segment(entry, bytes, epoch).await;
        }
        let mut reference = entry.clone();
        reference.content_digest = Some(crate::coord::blob_digest(&bytes));
        reference.object_path = pending_path(epoch, entry.wal_seq);
        let json = enc_json(&reference)
            .map_err(ConditionalPutError::Other)?
            .to_vec();
        let key = self.keys.meta_wal_log(entry.wal_seq);
        let mut checks = vec![
            Compare::value(self.keys.meta_epoch(), CompareOp::Equal, epoch.to_string()),
            Compare::create_revision(key.as_str(), CompareOp::Equal, 0),
            Compare::create_revision(self.keys.pending(entry.wal_seq), CompareOp::Equal, 0),
        ];
        // If the oldest outstanding slot is too far behind, use synchronous
        // objects instead. A stalled archiver cannot grow the Raft tail forever.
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
                TxnOp::put(self.keys.meta_wal_head(), json, None),
            ])
            .or_else([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(key, None),
            ]);
        let started = Instant::now();
        let (direct, response) = tokio::select! {
            biased;
            result = self.propose_wal(txn) => result.map_err(ConditionalPutError::Other)?,
            Some(outcome) = self.confirm_slow_proposal(&reference, epoch) => {
                tracing::debug!(target: "simpledb_wal_timing", wal_seq = entry.wal_seq,
                    index_us = started.elapsed().as_micros() as u64, direct = false, committed = false,
                    reconciled = outcome.is_ok(), payload_bytes = bytes.len(), "wal_replicated_txn");
                return outcome;
            }
        };
        tracing::debug!(target: "simpledb_wal_timing", wal_seq = entry.wal_seq,
            index_us = started.elapsed().as_micros() as u64, direct, committed = response.succeeded(),
            payload_bytes = bytes.len(), "wal_replicated_txn");
        if response.succeeded() {
            return Ok(());
        }
        if let Some(outcome) = known_outcome(&response, &reference, epoch) {
            return outcome;
        }
        tracing::warn!(
            wal_seq = entry.wal_seq,
            "replicated WAL backlog at limit, using synchronous object"
        );
        self.commit_wal_segment(entry, bytes, epoch).await
    }

    async fn read_pending(&self, seq: u64, path: &str) -> DbResult<Option<Bytes>> {
        let txn = Txn::new().and_then([
            TxnOp::get(self.keys.pending(seq), None),
            TxnOp::get(self.keys.meta_wal_log(seq), None),
        ]);
        let response = self
            .client
            .clone()
            .txn(txn)
            .await
            .map_err(|e| map_etcd_err("read replicated WAL", e))?;
        let mut ops = response.op_responses().into_iter();
        let (Some(TxnOpResponse::Get(data)), Some(TxnOpResponse::Get(log))) =
            (ops.next(), ops.next())
        else {
            return Err(DbError::Storage("incomplete replicated WAL read".into()));
        };
        let Some(kv) = log.kvs().first() else {
            return Ok(None);
        };
        let reference: WalEntryRef = dec_json(kv.value())?;
        let raw = if let Some(kv) = data.kvs().first() {
            if reference.object_path != path {
                return Err(DbError::Corruption(
                    "replicated WAL reference mismatch".into(),
                ));
            }
            Bytes::copy_from_slice(kv.value())
        } else {
            // An older scan saw the pending path before the archive switch.
            let Some(bytes) = self.store.get_wal(&reference.object_path).await? else {
                return Ok(None);
            };
            bytes
        };
        if reference.wal_seq != seq
            || reference.content_digest != Some(crate::coord::blob_digest(&raw))
        {
            return Err(DbError::Corruption(format!(
                "replicated WAL digest mismatch at {seq}"
            )));
        }
        Ok(Some(raw))
    }

    async fn archive(&self, epoch: Epoch) -> DbResult<ArchiveProgress> {
        self.refresh_route().await;
        let mut client = self.client.clone();
        let start = Instant::now();
        let mut cursor = self.archive_cursor.load(Ordering::Acquire);
        // A direct pack or control record can leave holes in the pending
        // keyspace. Sample the indexed bound before the linearizable scan.
        let indexed = self.voters.get().map(|g| g.indexed());
        let mut archive = Archive::default();
        let mut revisions = Vec::with_capacity(PAGE);
        let mut revision = 0;
        let mut pending = 0;
        // Bound every read and CAS independently of object size. Pinning the
        // first revision also prevents following a moving tail indefinitely.
        let mut scanned_all = false;
        'pack: loop {
            let options = GetOptions::new()
                .with_range(self.keys.pending(u64::MAX))
                .with_limit(PAGE as i64)
                .with_revision(revision);
            let page = client
                .get(self.keys.pending(cursor), Some(options))
                .await
                .map_err(|e| map_etcd_err("scan replicated WAL", e))?;
            if revision == 0 {
                if page.kvs().is_empty() {
                    if let Some(high) = indexed {
                        self.archive_cursor
                            .fetch_max(high.saturating_add(1), Ordering::Release);
                    }
                    return Ok(ArchiveProgress::default());
                }
                revision = page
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
                revisions.push(kv.mod_revision());
            }
            if !page.more() {
                scanned_all = true;
                break;
            }
            if revisions.len() >= PACK_ENTRIES {
                break;
            }
        }
        let (object, body, refs) = archive.finish()?;
        let size = body.len();
        let upload = Instant::now();
        self.store.put(&object, body).await?;
        let publish = Instant::now();
        for (page, revs) in refs.chunks(PAGE).zip(revisions.chunks(PAGE)) {
            self.publish_archive_page(&mut client, epoch, page, revs)
                .await?;
        }
        // A slow pending pack can be followed by many directly indexed packs.
        // Once every pending key at this revision is archived, skip those
        // holes without waiting for another poll. Later arrivals are beyond
        // the indexed bound sampled before this scan.
        if scanned_all && let Some(high) = indexed {
            self.archive_cursor
                .fetch_max(high.saturating_add(1), Ordering::Release);
        }
        let remaining = pending.saturating_sub(refs.len());
        tracing::debug!(target: "simpledb_wal_timing", first = refs[0].wal_seq,
            last = refs.last().unwrap().wal_seq, entries = refs.len(), remaining, bytes = size,
            read_us = upload.duration_since(start).as_micros() as u64,
            put_us = publish.duration_since(upload).as_micros() as u64,
            publish_us = publish.elapsed().as_micros() as u64,
            elapsed_us = start.elapsed().as_micros() as u64, "wal_archived");
        Ok(ArchiveProgress {
            archived: refs.len(),
            remaining,
        })
    }
}
