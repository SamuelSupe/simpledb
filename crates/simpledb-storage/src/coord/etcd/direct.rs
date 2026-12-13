//! Direct quorum WAL. The metadata CAS allocates the epoch, not the right to
//! overwrite voter history. Before installing a new active epoch the opener
//! obtains durable promises and publishes the complete intersecting suffix.
use super::*;
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, PAGE};
use crate::wal_voter::Group;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
struct Active {
    epoch: u64,
    members: [u128; 3],
}

impl EtcdKeys {
    pub(super) fn active_voters(&self) -> String {
        self.k("replicated/active")
    }
    fn read_through(&self) -> String {
        self.k("replicated/read-through")
    }
}

fn classify(e: DbError) -> ConditionalPutError {
    match e {
        DbError::WriterFenced => ConditionalPutError::AlreadyExists,
        other => ConditionalPutError::Other(other),
    }
}

impl EtcdMetadataBackend {
    // Older archivers could rewind the head to a page boundary inside
    // one committed index transaction. Only that same contiguous creation
    // revision is authoritative. A missing slot or another revision is
    // not proof of a recoverable prefix.
    async fn archived_suffix(
        &self,
        client: &mut Client,
        head: u64,
    ) -> DbResult<Option<(WalEntryRef, WalEntryRef)>> {
        let prefix = self.keys.meta_wal_log_prefix();
        let end = prefix_end(prefix.as_bytes()).ok_or(DbError::WriterFenced)?;
        let page = client
            .get(
                self.keys.meta_wal_log(head),
                Some(
                    GetOptions::new()
                        .with_range(end.to_vec())
                        .with_limit(PAGE as i64 + 1),
                ),
            )
            .await
            .map_err(|e| map_etcd_err("check archived WAL suffix", e))?;
        let Some(first) = page.kvs().first() else {
            return Ok(None);
        };
        if page.kvs().len() == 1 && first.key() == self.keys.meta_wal_log(head).as_bytes() {
            return Ok(None);
        }
        let old: WalEntryRef = dec_json(first.value())?;
        if page.more() || page.kvs().len() > PAGE || !old.object_path.contains(".wpack#") {
            return Err(DbError::Corruption(
                "unexpected WAL index beyond head".into(),
            ));
        }
        let mut last = old.clone();
        for (offset, kv) in page.kvs().iter().enumerate() {
            let seq = head
                .checked_add(offset as u64)
                .ok_or(DbError::WriterFenced)?;
            let entry: WalEntryRef = dec_json(kv.value())?;
            if kv.create_revision() != first.create_revision()
                || kv.key() != self.keys.meta_wal_log(seq).as_bytes()
                || entry.wal_seq != seq
                || entry.writer_epoch != old.writer_epoch
                || entry.max_ts < last.max_ts
                || entry.content_digest.is_none()
                || entry.is_fence_marker
            {
                return Err(DbError::Corruption(format!(
                    "invalid archived WAL suffix at {seq}"
                )));
            }
            last = entry;
        }
        Ok(Some((old, last)))
    }

    pub(super) async fn recover_voters(&self, epoch: u64, lease: Option<i64>) -> DbResult<()> {
        let Some((config, enable)) = self.voter_config.get() else {
            return Ok(());
        };
        let mut client = self.client.clone();
        let active = client
            .get(self.keys.active_voters(), None)
            .await
            .map_err(|e| map_etcd_err("voter epoch", e))?;
        let previous = active
            .kvs()
            .first()
            .map(|kv| dec_json::<Active>(kv.value()))
            .transpose()?;
        if !enable && previous.is_none() {
            return Ok(());
        }
        let cluster = active
            .header()
            .ok_or_else(|| DbError::Storage("no cluster identity".into()))?
            .cluster_id();
        let scope = format!("{cluster}:{}", self.keys.base);
        let head = self.metadata_heads().await?.ok_or(DbError::WriterFenced)?.1;
        let repair = if previous.is_some() && head != 0 {
            self.archived_suffix(&mut client, head).await?
        } else {
            None
        };
        let head = repair.as_ref().map_or(head, |(_, last)| last.wal_seq);
        let (group, tail) = Group::prepare(
            config,
            scope,
            epoch,
            previous.as_ref().map_or(0, |a| a.epoch),
            head,
            previous.map(|a| a.members),
        )
        .await?;
        // Do not discard the previous epoch's promise record if publication
        // stops halfway. The next attempt resumes at the new canonical head.
        self.index_pages(&group, head, &tail, &[]).await?;
        let mut checks = vec![Compare::value(
            self.keys.meta_epoch(),
            CompareOp::Equal,
            epoch.to_string(),
        )];
        if let Some(id) = lease {
            checks.push(Compare::lease(
                self.keys.ha_leader_claim(),
                CompareOp::Equal,
                id,
            ));
        }
        let change = if *enable {
            let record = Active {
                epoch,
                members: group.members,
            };
            TxnOp::put(self.keys.active_voters(), enc_json(&record)?.to_vec(), None)
        } else {
            TxnOp::delete(self.keys.active_voters(), None)
        };
        let mut updates = vec![change];
        if let Some((old, last)) = &repair
            && tail.is_empty()
        {
            // A new suffix already published by index_pages supersedes the
            // stale head. Otherwise repair it atomically with activation.
            let key = self.keys.meta_wal_head();
            checks.push(Compare::value(
                key.as_str(),
                CompareOp::Equal,
                enc_json(old)?.to_vec(),
            ));
            updates.push(TxnOp::put(key, enc_json(last)?.to_vec(), None));
        }
        let result = client
            .txn(Txn::new().when(checks).and_then(updates))
            .await
            .map_err(|e| map_etcd_err("activate voters", e))?;
        if !result.succeeded() {
            return Err(DbError::WriterFenced);
        }
        tracing::info!(
            epoch,
            indexed = head,
            recovered = tail.len(),
            enable,
            "WAL voter recovery complete"
        );
        if *enable {
            let oldest = client
                .get(
                    self.keys.pending(0),
                    Some(
                        GetOptions::new()
                            .with_range(self.keys.pending(u64::MAX))
                            .with_limit(1)
                            .with_keys_only(),
                    ),
                )
                .await
                .map_err(|e| map_etcd_err("oldest pending WAL", e))?;
            let floor = match oldest.kvs().first() {
                Some(kv) => std::str::from_utf8(kv.key())
                    .ok()
                    .and_then(|s| s.rsplit('/').next()?.parse::<u64>().ok())
                    .ok_or_else(|| DbError::Corruption("invalid pending WAL key".into()))?,
                None => group.indexed().saturating_add(1),
            };
            self.archive_cursor.store(floor, Ordering::Release);
            self.voters.set(group).map_err(|_| DbError::WriterFenced)?;
        }
        Ok(())
    }

    // Publish one bounded prefix at a time. Repeating a timed-out call can
    // overlap a different page boundary, so reconcile using the actual head
    // and compare each candidate frame's identity before releasing it.
    async fn index_pages(
        &self,
        group: &Group,
        base: u64,
        data: &[Bytes],
        packed: &[WalEntryRef],
    ) -> DbResult<()> {
        let mut offset = 0;
        while offset < data.len() {
            // Keep the two publication forms on separate pages. A lost reply
            // may be retried using either form, so always check both keys.
            let archived = offset < packed.len();
            let stop = if archived { packed.len() } else { data.len() };
            let mut checks = vec![Compare::value(
                self.keys.meta_epoch(),
                CompareOp::Equal,
                group.epoch().to_string(),
            )];
            let mut ops = Vec::new();
            let mut entries = Vec::new();
            let mut bytes = 0;
            let mut head = Vec::new();
            for raw in data[offset..stop].iter().take(PAGE) {
                if !archived && bytes + raw.len() > 1024 * 1024 {
                    break;
                }
                let seq = base + offset as u64 + entries.len() as u64 + 1;
                let r = if archived {
                    packed[offset + entries.len()].clone()
                } else {
                    let seg = WalSegment::decode(raw)?;
                    WalEntryRef {
                        wal_seq: seg.wal_seq,
                        writer_epoch: seg.writer_epoch,
                        max_ts: seg.max_ts,
                        commit_unix_ms: seg.commit_unix_ms,
                        object_path: replicated::pending_path(seg.writer_epoch, seq),
                        is_fence_marker: seg.is_fence_marker,
                        content_digest: Some(crate::coord::blob_digest(raw)),
                    }
                };
                if r.wal_seq != seq || r.is_fence_marker || r.writer_epoch > group.epoch() {
                    return Err(DbError::Corruption(format!(
                        "invalid direct WAL sequence {seq}"
                    )));
                }
                head = enc_json(&r)?.to_vec();
                let key = self.keys.meta_wal_log(seq);
                let payload = self.keys.pending(seq);
                checks.push(Compare::create_revision(&key[..], CompareOp::Equal, 0));
                checks.push(Compare::create_revision(&payload[..], CompareOp::Equal, 0));
                if !archived {
                    ops.push(TxnOp::put(payload, raw.to_vec(), None));
                }
                ops.push(TxnOp::put(key, head.clone(), None));
                bytes += raw.len();
                entries.push(r);
            }
            ops.push(TxnOp::put(self.keys.meta_wal_head(), head, None));
            let txn = Txn::new().when(checks).and_then(ops).or_else([
                TxnOp::get(self.keys.meta_epoch(), None),
                TxnOp::get(self.keys.meta_wal_head(), None),
            ]);
            let resp = self
                .client
                .clone()
                .txn(txn)
                .await
                .map_err(|e| map_etcd_err("index voter prefix", e))?;
            let published_pack = archived && resp.succeeded();
            let count = if resp.succeeded() {
                entries.len()
            } else {
                let (current, slot) = parse_or_else_epoch_and_kv(&resp);
                if current != group.epoch() {
                    return Err(DbError::WriterFenced);
                }
                let (_, raw) = slot.ok_or(DbError::WriterFenced)?;
                let last = dec_json::<WalEntryRef>(&raw)?.wal_seq;
                let mut matched = 0;
                for r in &entries {
                    if r.wal_seq > last {
                        break;
                    }
                    let actual = self
                        .get_wal_ref(r.wal_seq)
                        .await?
                        .ok_or(DbError::WriterFenced)?;
                    if actual.writer_epoch != r.writer_epoch
                        || actual.wal_seq != r.wal_seq
                        || actual.content_digest != r.content_digest
                        || actual.max_ts != r.max_ts
                    {
                        return Err(DbError::WriterFenced);
                    }
                    matched += 1;
                }
                if matched == 0 {
                    return Err(DbError::WriterFenced);
                }
                matched
            };
            offset += count;
            group.indexed_through(base + offset as u64)?;
            if published_pack {
                // Never jump over a pending prefix, including a prior
                // ambiguous creation reconciled from its canonical index.
                let _ = self.archive_cursor.compare_exchange(
                    entries[0].wal_seq,
                    base + offset as u64 + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
            tracing::debug!(target:"simpledb_wal_timing", first=entries[0].wal_seq, last=base+offset as u64, count, bytes, published_pack, "wal_voter_index");
        }
        Ok(())
    }

    pub(super) async fn flush_voters(&self) -> DbResult<()> {
        if let Some(g) = self.voters.get() {
            let _guard = g.publish.lock().await;
            let (base, entries) = g.prefix(g.committed());
            self.index_pages(g, base, &entries, &[]).await?;
        }
        Ok(())
    }

    pub(super) fn can_stage(&self, entry: &WalEntryRef, bytes: &Bytes) -> bool {
        !entry.is_fence_marker
            && bytes.len() <= MAX_ENTRY_BYTES
            && entry
                .wal_seq
                .saturating_sub(self.archive_cursor.load(Ordering::Acquire))
                < super::replicated::MAX_PENDING
    }

    pub(super) async fn commit_direct(
        &self,
        group: &Group,
        entry: &WalEntryRef,
        bytes: Bytes,
        epoch: u64,
    ) -> Result<(), ConditionalPutError> {
        if !self.can_stage(entry, &bytes) {
            return self.commit_wal_segment(entry, bytes, epoch).await;
        }
        let seq = entry.wal_seq;
        let start = Instant::now();
        if !group.stage(epoch, seq, bytes.clone()).map_err(classify)? {
            self.flush_voters().await.map_err(classify)?;
            if !group.stage(epoch, seq, bytes.clone()).map_err(classify)? {
                return Err(ConditionalPutError::AlreadyExists);
            }
        }
        // A timeout is ambiguous. Never reuse a proposed sequence. Let the
        // next owner intersect the voting set before accepting new work.
        tokio::time::timeout(
            Duration::from_millis(self.cfg.request_timeout_ms.max(500)),
            group.confirm(seq),
        )
        .await
        .map_err(|_| ConditionalPutError::AlreadyExists)?
        .map_err(classify)?;
        tracing::debug!(target:"simpledb_wal_timing",wal_seq=seq,index_us=start.elapsed().as_micros() as u64,
            direct=true,committed=true,payload_bytes=bytes.len(),indexed=group.indexed(),voters=true,"wal_replicated_txn");
        Ok(())
    }

    // Only the periodic publisher tries a pack. Drains, takeover, and a full
    // voter queue must still be able to index while object storage is down.
    async fn publish_confirmed(&self, group: &Group) -> DbResult<()> {
        let through = group.committed();
        let (base, data) = group.prefix(through);
        if data.is_empty() {
            return Ok(());
        }
        // A stalled pending prefix already has an archiver. Preserve the
        // remaining backlog budget for that writer instead of repeatedly
        // racing it with speculative PUTs to the same object store.
        let oldest = self.archive_cursor.load(Ordering::Acquire);
        if base.saturating_add(1).saturating_sub(oldest) >= replicated::MAX_PENDING / 2 {
            return self.flush_voters().await;
        }
        let mut archive = Archive::default();
        for (i, raw) in data.iter().enumerate() {
            let seg = WalSegment::decode(raw)?;
            if seg.writer_epoch != group.epoch()
                || seg.wal_seq != base + i as u64 + 1
                || seg.is_fence_marker
            {
                return Err(DbError::Corruption("invalid confirmed voter prefix".into()));
            }
            if !archive.accepts(&seg, raw.len()) {
                break;
            }
            archive.push(&seg, raw);
        }
        let (path, body, refs) = archive.finish()?;
        let size = body.len();
        let start = Instant::now();
        // The pack name is unique. An ambiguous PUT cannot be published or
        // deleted here. Normal pack GC can collect it after the checkpoint.
        let uploaded = matches!(
            tokio::time::timeout(Duration::from_millis(60), self.store.put(&path, body)).await,
            Ok(Ok(()))
        );
        let put_us = start.elapsed().as_micros() as u64;
        let _guard = group.publish.lock().await;
        let indexed = group.indexed();
        if indexed >= through {
            return Ok(());
        }
        // A foreground drain may have advanced the canonical prefix during
        // the PUT. Only its not-yet-indexed suffix is still ours to publish.
        let skip = (indexed - base) as usize;
        let packed = if uploaded {
            refs.get(skip..).unwrap_or_default()
        } else {
            &[]
        };
        tracing::debug!(target:"simpledb_wal_timing", first=base+1, through, size, put_us, uploaded, skip, "wal_voter_pack");
        self.index_pages(group, indexed, &data[skip..], packed)
            .await
    }

    // PITR only has a coordinator, not the live primary's RAM. Publish a
    // read revision acquired *before* snapshotting the confirmed prefix.
    // A reader waits for a strictly later revision or a completed handoff.
    pub(super) async fn checkpoint_voters(&self, epoch: u64) -> DbResult<()> {
        let Some(group) = self.voters.get() else {
            return Ok(());
        };
        if group.epoch() != epoch {
            return Err(DbError::WriterFenced);
        }
        let mut client = self.client.clone();
        let read = client
            .get(self.keys.meta_epoch(), None)
            .await
            .map_err(|e| map_etcd_err("WAL read barrier", e))?;
        let rev = read.header().ok_or(DbError::WriterFenced)?.revision();
        self.publish_confirmed(group).await?;
        let resp = client
            .txn(
                Txn::new()
                    .when([Compare::value(
                        self.keys.meta_epoch(),
                        CompareOp::Equal,
                        epoch.to_string(),
                    )])
                    .and_then([TxnOp::put(self.keys.read_through(), rev.to_string(), None)]),
            )
            .await
            .map_err(|e| map_etcd_err("WAL publication barrier", e))?;
        if !resp.succeeded() {
            return Err(DbError::WriterFenced);
        }
        Ok(())
    }

    pub(super) async fn wait_voter_index(&self) -> DbResult<()> {
        let mut client = self.client.clone();
        let snapshot = client
            .get(self.keys.active_voters(), None)
            .await
            .map_err(|e| map_etcd_err("inspect voter mode", e))?;
        if snapshot.kvs().is_empty() {
            return Ok(());
        }
        let start = snapshot.header().ok_or(DbError::WriterFenced)?.revision();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let req = Txn::new().and_then([
                    TxnOp::get(self.keys.active_voters(), None),
                    TxnOp::get(self.keys.read_through(), None),
                ]);
                let resp = client
                    .txn(req)
                    .await
                    .map_err(|e| map_etcd_err("WAL visibility barrier", e))?;
                let ops = resp.op_responses();
                let [TxnOpResponse::Get(mode), TxnOpResponse::Get(barrier)] = ops.as_slice() else {
                    return Err(DbError::Storage("missing WAL visibility barrier".into()));
                };
                if mode.kvs().is_empty()
                    || mode.kvs()[0].mod_revision() > start
                    || barrier
                        .kvs()
                        .first()
                        .and_then(|kv| kv.value_str().ok()?.parse::<i64>().ok())
                        .is_some_and(|r| r > start)
                {
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| DbError::Storage("PITR requires the active voter WAL to be indexed".into()))?
    }
}

#[cfg(test)]
#[tokio::test]
#[ignore = "requires a live etcd endpoint in SIMPLEDB_TEST_ETCD_ENDPOINTS"]
async fn live_pack_retry_preserves_pending_predecessor_and_excludes_unconfirmed_tail() {
    use crate::coord::ReplicatedWal;
    use crate::wal::TxnWalRecord;
    let cfg = EtcdConfig {
        endpoints: std::env::var("SIMPLEDB_TEST_ETCD_ENDPOINTS")
            .unwrap()
            .split(',')
            .map(str::to_owned)
            .collect(),
        prefix: format!("/test-voter-pack-{}", ulid::Ulid::new()),
        ..Default::default()
    };
    let namespace = format!("{}/", cfg.prefix);
    let store = ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap();
    let backend = EtcdMetadataBackend::connect(cfg, store.clone())
        .await
        .unwrap();
    let (manifest, _) = backend.open_and_fence_manifest(0, None).await.unwrap();
    let epoch = manifest.writer_epoch;
    let end = PAGE as u64 + 2;
    let group = Group::test_group(epoch, [end, end, 0]);
    for seq in 1..=end + 1 {
        let seg = WalSegment {
            writer_epoch: epoch,
            wal_seq: seq,
            min_ts: seq,
            max_ts: seq,
            commit_unix_ms: seq,
            is_fence_marker: false,
            records: vec![TxnWalRecord {
                commit_ts: seq,
                tenant_id: 1,
                ops: vec![],
            }],
            dropped_tenants: vec![],
            required_manifest_id: 0,
        };
        let raw = seg.encode().unwrap();
        if seq == 1 {
            // The first payload and head reached etcd, but the original
            // publisher did not receive the reply before retrying as a pack.
            let entry = WalEntryRef {
                wal_seq: seq,
                writer_epoch: epoch,
                max_ts: seq,
                commit_unix_ms: seq,
                object_path: String::new(),
                is_fence_marker: false,
                content_digest: None,
            };
            backend.replicate(&entry, raw.clone(), epoch).await.unwrap();
        }
        assert!(group.stage(epoch, seq, raw).unwrap());
        if seq <= end {
            group.confirm(seq).await.unwrap();
        }
    }
    backend.archive_cursor.store(1, Ordering::Release);
    assert!(backend.voters.set(group).is_ok());
    backend.checkpoint_voters(epoch).await.unwrap();
    let pending = backend.get_wal_ref(1).await.unwrap().unwrap();
    assert_eq!(pending.object_path, replicated::pending_path(epoch, 1));
    let refs = backend.list_wal_refs_after(1).await.unwrap();
    assert_eq!(refs.len() as u64, end - 1);
    for (offset, entry) in refs.iter().enumerate() {
        assert!(entry.object_path.contains(".wpack#"));
        let raw = store.get_wal(&entry.object_path).await.unwrap().unwrap();
        assert_eq!(WalSegment::decode(&raw).unwrap().wal_seq, offset as u64 + 2);
        assert_eq!(entry.content_digest, Some(crate::coord::blob_digest(&raw)));
    }
    assert_eq!(backend.metadata_heads().await.unwrap().unwrap().1, end);
    // The same small write at the pressure boundary must become eligible
    // immediately after the sole pending key is archived, before the next poll.
    let probe = WalEntryRef {
        wal_seq: end + replicated::MAX_PENDING,
        ..pending.clone()
    };
    let payload = backend
        .read_pending(1, &pending.object_path)
        .await
        .unwrap()
        .unwrap();
    assert!(!backend.can_stage(&probe, &payload));
    assert_eq!(backend.archive(epoch).await.unwrap().archived, 1);
    assert!(backend.can_stage(&probe, &payload));
    assert_eq!(backend.archive(epoch).await.unwrap().archived, 0);
    assert!(backend.get_wal_ref(end + 1).await.unwrap().is_none());
    assert_eq!(backend.voters.get().unwrap().indexed(), end);
    backend
        .client
        .clone()
        .delete(namespace, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}
