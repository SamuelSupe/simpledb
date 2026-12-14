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
pub(super) fn classify(e: DbError) -> ConditionalPutError {
    match e {
        DbError::WriterFenced => ConditionalPutError::AlreadyExists,
        o => ConditionalPutError::Other(o),
    }
}
impl EtcdMetadataBackend {
    pub(super) async fn recover_voters(&self, epoch: u64, lease: Option<i64>) -> DbResult<()> {
        let Some((config, enable)) = self.voter_config.get() else {
            return Ok(());
        };
        let mut cli = self.client.clone();
        let active = cli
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
        let head = self.metadata_heads().await?.ok_or(DbError::WriterFenced)?.1;
        let (group, tail) = Group::prepare(
            config,
            format!("{cluster}:{}", self.keys.base),
            epoch,
            previous.as_ref().map_or(0, |a| a.epoch),
            head,
            previous.map(|a| a.members),
        )
        .await?;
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
        let updates = vec![if *enable {
            TxnOp::put(
                self.keys.active_voters(),
                enc_json(&Active {
                    epoch,
                    members: group.members,
                })?
                .to_vec(),
                None,
            )
        } else {
            TxnOp::delete(self.keys.active_voters(), None)
        }];
        if !cli
            .txn(Txn::new().when(checks).and_then(updates))
            .await
            .map_err(|e| map_etcd_err("activate voters", e))?
            .succeeded()
        {
            return Err(DbError::WriterFenced);
        }
        if *enable {
            let oldest = cli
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
    async fn index_pages(
        &self,
        group: &Group,
        base: u64,
        data: &[Bytes],
        packed: &[WalEntryRef],
    ) -> DbResult<()> {
        let mut off = 0;
        while off < data.len() {
            let archived = off < packed.len();
            let stop = if archived { packed.len() } else { data.len() };
            let mut checks = vec![Compare::value(
                self.keys.meta_epoch(),
                CompareOp::Equal,
                group.epoch().to_string(),
            )];
            let (mut ops, mut entries, mut bytes, mut head) =
                (Vec::new(), Vec::new(), 0usize, Vec::new());
            for raw in data[off..stop].iter().take(PAGE) {
                if !archived && bytes + raw.len() > 1024 * 1024 {
                    break;
                }
                let seq = base + off as u64 + entries.len() as u64 + 1;
                let r = if archived {
                    packed[off + entries.len()].clone()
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
                let (key, payload) = (self.keys.meta_wal_log(seq), self.keys.pending(seq));
                checks.push(Compare::create_revision(&key[..], CompareOp::Equal, 0));
                checks.push(Compare::create_revision(&payload[..], CompareOp::Equal, 0));
                if !archived {
                    ops.push(TxnOp::put(payload, raw.to_vec(), None));
                }
                ops.push(TxnOp::put(key, head.clone(), None));
                bytes += raw.len();
                entries.push(r);
            }
            let last_seq = entries.last().map_or(base, |r| r.wal_seq);
            ops.push(self.wal_head_put_op(last_seq, head));
            let resp = self
                .client
                .clone()
                .txn(Txn::new().when(checks).and_then(ops).or_else([
                    TxnOp::get(self.keys.meta_epoch(), None),
                    TxnOp::get(self.keys.meta_wal_head(), None),
                ]))
                .await
                .map_err(|e| map_etcd_err("index voter prefix", e))?;
            let pub_pack = archived && resp.succeeded();
            let count = if resp.succeeded() {
                entries.len()
            } else {
                let (cur, slot) = parse_or_else_epoch_and_kv(&resp);
                if cur != group.epoch() {
                    return Err(DbError::WriterFenced);
                }
                let last = dec_json::<WalEntryRef>(&slot.ok_or(DbError::WriterFenced)?.1)?.wal_seq;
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
            off += count;
            group.indexed_through(base + off as u64)?;
            if pub_pack {
                let _ = self.archive_cursor.compare_exchange(
                    entries[0].wal_seq,
                    base + off as u64 + 1,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                );
            }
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
    pub(super) fn can_stage(&self, e: &WalEntryRef, bytes: &Bytes) -> bool {
        !e.is_fence_marker
            && bytes.len() <= MAX_ENTRY_BYTES
            && e.wal_seq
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
        if !group.stage(epoch, seq, bytes.clone()).map_err(classify)? {
            self.flush_voters().await.map_err(classify)?;
            if !group.stage(epoch, seq, bytes).map_err(classify)? {
                return Err(ConditionalPutError::AlreadyExists);
            }
        }
        // BUG-139: transient quorum confirm timeout MUST be retryable (`Other`), NOT
        // `AlreadyExists` (which bypasses retry and falsely self-fences a healthy primary).
        // Real epoch preemption still fails fast via `WriterFenced` -> `AlreadyExists` once
        // >= 2 voters return `Reply::Rejected` or the HA lease fence triggers.
        tokio::time::timeout(
            Duration::from_millis(self.cfg.request_timeout_ms.max(3_000)),
            group.confirm(seq),
        )
        .await
        .map_err(|_| {
            ConditionalPutError::Other(DbError::Storage(format!(
                "WAL voter quorum confirm timed out at wal_seq={seq}"
            )))
        })?
        .map_err(classify)
    }
    async fn publish_confirmed(&self, group: &Group) -> DbResult<()> {
        let through = group.committed();
        let (base, data) = group.prefix(through);
        if data.is_empty() {
            return Ok(());
        }
        // BUG-71: always prefer S3 pack upload under backlog (avoid dumping raw 64KB payloads into etcd pending/),
        // and clean up timed-out orphan `.wpack` uploads.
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
        let uploaded = matches!(
            tokio::time::timeout(Duration::from_millis(60), self.store.put(&path, body)).await,
            Ok(Ok(()))
        );
        if !uploaded {
            let (st, p) = (self.store.clone(), path);
            tokio::spawn(async move {
                let _ = st.delete(&p).await;
            });
        }
        let _guard = group.publish.lock().await;
        let indexed = group.indexed();
        if indexed >= through {
            return Ok(());
        }
        let skip = (indexed - base) as usize;
        self.index_pages(
            group,
            indexed,
            &data[skip..],
            if uploaded {
                refs.get(skip..).unwrap_or_default()
            } else {
                &[]
            },
        )
        .await
    }
    pub(super) async fn checkpoint_voters(&self, epoch: u64) -> DbResult<()> {
        let Some(group) = self.voters.get() else {
            return Ok(());
        };
        if group.epoch() != epoch {
            return Err(DbError::WriterFenced);
        }
        let mut cli = self.client.clone();
        let rev = cli
            .get(self.keys.meta_epoch(), None)
            .await
            .map_err(|e| map_etcd_err("WAL read barrier", e))?
            .header()
            .ok_or(DbError::WriterFenced)?
            .revision();
        self.publish_confirmed(group).await?;
        let resp = cli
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
        let mut cli = self.client.clone();
        let snap = cli
            .get(self.keys.active_voters(), None)
            .await
            .map_err(|e| map_etcd_err("inspect voter mode", e))?;
        if snap.kvs().is_empty() {
            return Ok(());
        }
        let start = snap.header().ok_or(DbError::WriterFenced)?.revision();
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let resp = cli
                    .txn(Txn::new().and_then([
                        TxnOp::get(self.keys.active_voters(), None),
                        TxnOp::get(self.keys.read_through(), None),
                    ]))
                    .await
                    .map_err(|e| map_etcd_err("WAL visibility barrier", e))?;
                let ops = resp.op_responses();
                let [TxnOpResponse::Get(mode), TxnOpResponse::Get(bar)] = ops.as_slice() else {
                    return Err(DbError::Storage("missing WAL visibility barrier".into()));
                };
                if mode.kvs().is_empty()
                    || mode.kvs()[0].mod_revision() > start
                    || bar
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
    let (ns, store) = (
        format!("{}/", cfg.prefix),
        ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap(),
    );
    let backend = EtcdMetadataBackend::connect(cfg, store.clone())
        .await
        .unwrap();
    let (manifest, _) = backend.open_and_fence_manifest(0, None).await.unwrap();
    let (epoch, end) = (manifest.writer_epoch, PAGE as u64 + 2);
    let group = Group::test_group(epoch, [end, end, 0]);
    for seq in 1..=end + 1 {
        let raw = WalSegment {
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
        }
        .encode()
        .unwrap();
        if seq == 1 {
            backend
                .replicate(
                    &WalEntryRef {
                        wal_seq: seq,
                        writer_epoch: epoch,
                        max_ts: seq,
                        commit_unix_ms: seq,
                        object_path: String::new(),
                        is_fence_marker: false,
                        content_digest: None,
                    },
                    raw.clone(),
                    epoch,
                )
                .await
                .unwrap();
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
    for (off, e) in refs.iter().enumerate() {
        assert!(e.object_path.contains(".wpack#"));
        let raw = store.get_wal(&e.object_path).await.unwrap().unwrap();
        assert_eq!(WalSegment::decode(&raw).unwrap().wal_seq, off as u64 + 2);
        assert_eq!(e.content_digest, Some(crate::coord::blob_digest(&raw)));
    }
    assert_eq!(backend.metadata_heads().await.unwrap().unwrap().1, end);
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
        .delete(ns, Some(DeleteOptions::new().with_prefix()))
        .await
        .unwrap();
}
