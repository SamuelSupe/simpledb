//! Direct quorum WAL. The metadata CAS allocates the epoch, not the right to
//! overwrite voter history. Before installing a new active epoch the opener
//! obtains durable promises and publishes the complete intersecting suffix.
use super::*;
use crate::wal_archive::{MAX_ENTRY_BYTES, PAGE, PENDING_SUFFIX};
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
        self.index_pages(&group, head, &tail).await?;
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
        let result = client
            .txn(Txn::new().when(checks).and_then([change]))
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
    async fn index_pages(&self, group: &Group, base: u64, data: &[Bytes]) -> DbResult<()> {
        let mut offset = 0;
        while offset < data.len() {
            let mut checks = vec![Compare::value(
                self.keys.meta_epoch(),
                CompareOp::Equal,
                group.epoch().to_string(),
            )];
            let mut ops = Vec::new();
            let mut entries = Vec::new();
            let mut bytes = 0;
            let mut head = Vec::new();
            for raw in data[offset..].iter().take(PAGE) {
                if bytes + raw.len() > 1024 * 1024 {
                    break;
                }
                let seg = WalSegment::decode(raw)?;
                let seq = base + offset as u64 + entries.len() as u64 + 1;
                if seg.wal_seq != seq || seg.is_fence_marker || seg.writer_epoch > group.epoch() {
                    return Err(DbError::Corruption(format!(
                        "invalid direct WAL sequence {seq}"
                    )));
                }
                let r = WalEntryRef {
                    wal_seq: seq,
                    writer_epoch: seg.writer_epoch,
                    max_ts: seg.max_ts,
                    commit_unix_ms: seg.commit_unix_ms,
                    object_path: format!(
                        "wal/e{:010}_s{seq:020}{PENDING_SUFFIX}",
                        seg.writer_epoch
                    ),
                    is_fence_marker: false,
                    content_digest: Some(crate::coord::blob_digest(raw)),
                };
                head = enc_json(&r)?.to_vec();
                let key = self.keys.meta_wal_log(seq);
                let payload = self.keys.pending(seq);
                checks.push(Compare::create_revision(&key[..], CompareOp::Equal, 0));
                checks.push(Compare::create_revision(&payload[..], CompareOp::Equal, 0));
                ops.push(TxnOp::put(payload, raw.to_vec(), None));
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
            tracing::debug!(target:"simpledb_wal_timing", first=entries[0].wal_seq, last=base+offset as u64, count, bytes, "wal_voter_index");
        }
        Ok(())
    }

    pub(super) async fn flush_voters(&self) -> DbResult<()> {
        if let Some(g) = self.voters.get() {
            let _guard = g.publish.lock().await;
            let (base, entries) = g.prefix(g.committed());
            self.index_pages(g, base, &entries).await?;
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
        self.flush_voters().await?;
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
