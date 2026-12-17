use super::*;
use crate::wal_archive::{Archive, MAX_ENTRY_BYTES, MAX_VOTER_ENTRY_BYTES, PAGE};
use crate::wal_voter::{Group, VolumeAnchor};
use serde::{Deserialize, Serialize};
def_struct! {
    #[derive(Serialize, Deserialize)]
    struct Active {
        epoch: u64,
        members: [u128; 3],
        #[serde(default)] anchors: Option<[VolumeAnchor; 3]>,
        #[serde(default)] max_anchored_seq: u64,
    }
}
fn merge_anchors(a: Option<[VolumeAnchor; 3]>, b: Option<[VolumeAnchor; 3]>) -> Option<[VolumeAnchor; 3]> {
    match (a, b) {
        (None, None) => None,
        (Some(x), None) | (None, Some(x)) => Some(x),
        (Some(mut x), Some(y)) => {
            for (s, o) in x.iter_mut().zip(y) {
                if s.volume_id == 0 { s.volume_id = o.volume_id; }
                if s.disk_binding == 0 { s.disk_binding = o.disk_binding; }
                s.min_promised_epoch = s.min_promised_epoch.max(o.min_promised_epoch);
                s.min_synced_seq = s.min_synced_seq.max(o.min_synced_seq);
                s.min_indexed_seq = s.min_indexed_seq.max(o.min_indexed_seq);
            }
            Some(x)
        }
    }
}
def_fns! { pub(super) fn classify(e: E) -> Cpe { pick!(let E::WriterFenced = e => Cpe::AlreadyExists; Cpe::Other(e)) } }
impl EtcdMetadataBackend {
    def_fns! {
        pub(super) async fn flush_voters(&self) -> R<()> {
            if let Some(g) = self.voters.get() {
                let _g = g.publish.lock().await; let (base, es) = g.prefix(g.committed()); self.index_pages(g, base, &es, &[], None).await?;
            }
            Ok(())
        }
        pub(super) fn can_stage(&self, e: &Wref, b: &B) -> bool {
            !e.is_fence_marker && b.len() <= MAX_VOTER_ENTRY_BYTES && e.wal_seq.saturating_sub(self.archive_cursor.load(ACQ)) < replicated::MAX_PENDING
        }
        pub(super) async fn commit_direct(&self, g: &Group, e: &Wref, b: B, ep: u64) -> Result<(), Cpe> {
            when!(!self.can_stage(e, &b) => return self.commit_wal_segment(e, b, ep).await); let seq = e.wal_seq;
            if !g.stage(ep, seq, b.clone()).map_err(classify)? {
                self.flush_voters().await.map_err(classify)?; bail_if!(!g.stage(ep, seq, b).map_err(classify)?, Cpe::AlreadyExists);
            }
            // M0.1: Once staged to voters, >=1 voter may persist this batch; any confirm error or
            // timeout leaves the commit fate indeterminate (CommitOutcomeUnknown, never blind retry).
            let r = tokio::time::timeout(ms(self.cfg.request_timeout_ms.max(3_000)), g.confirm(seq)).await;
            match r {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(Cpe::Other(E::CommitOutcomeUnknown(format!("WAL voter confirm outcome unknown at epoch {ep} seq {seq}: {err}")))),
                Err(_) => Err(Cpe::Other(E::CommitOutcomeUnknown(format!("WAL voter confirm timeout at epoch {ep} seq {seq}")))),
            }
        }
        pub(super) async fn checkpoint_voters(&self, ep: u64) -> R<()> {
            let g = some_or!(self.voters.get() => return Ok(())); bail_if!(g.epoch() != ep, E::WriterFenced);
            let rev = self.get(self.keys.ep(), None, "WAL barrier").await?.header().ok_or(E::WriterFenced)?.revision();
            // Only the final successful page can publish the read barrier.
            // An empty prefix, a concurrent flush or a reconciled write still
            // needs its own epoch-checked transaction.
            ret_if!(self.publish_confirmed(g, rev).await?, Ok(()));
            self.txn_fenced(self.cmp_ep_and_lease(ep), vec![put_op(self.keys.rt(), rev.to_string())], "WAL publication barrier").await
        }
        pub(super) async fn wait_voter_index(&self) -> R<()> {
            let snap = self.get(self.keys.voters(), None, "inspect voter mode").await?; ret_if!(snap.kvs().is_empty(), Ok(()));
            let st = snap.header().ok_or(E::WriterFenced)?.revision(); let wait = async {
                loop {
                    let (m, b) = get_pair(&self.client.active(), self.keys.voters(), self.keys.rt(), "WAL barrier").await?;
                    let bar = b.kvs().first().and_then(|k| k.value_str().ok()?.parse::<i64>().ok());
                    ret_if!(m.kvs().is_empty() || m.kvs()[0].mod_revision() > st || bar.is_some_and(|r| r > st), Ok(()));
                    tokio::time::sleep(ms(50)).await;
                }
            }; tokio::time::timeout(Duration::from_secs(10), wait).await.map_err(|_| sto("PITR requires active voter WAL to be indexed"))?
        }
        pub(super) async fn recover_voters(&self, ep: u64, lid: Option<i64>) -> R<()> {
        let (cfg, en) = some_or!(self.voter_config.get() => return Ok(()));
        let (act, anc_resp) = get_pair(&self.client.active(), self.keys.voters(), self.keys.anchors(), "voter epoch+anchors").await?;
        let prev = kv_json::<Active>(&act)?; ret_if!(!en && prev.is_none(), Ok(()));
        let prev_anchors = merge_anchors(prev.as_ref().and_then(|a| a.anchors), kv_json::<[VolumeAnchor; 3]>(&anc_resp)?);
        let cid = act.header().ok_or_else(|| sto("no cluster identity"))?.cluster_id();
        let head = self.metadata_heads().await?.ok_or(E::WriterFenced)?.1;
        let (pep, mems) = (prev.as_ref().map_or(0, |a| a.epoch), prev.map(|a| a.members)); let scope = format!("{cid}:{}", self.keys.0);
        let (g, tail) = Group::prepare_anchored(cfg, scope, ep, pep, head, mems, prev_anchors).await?;
        self.index_pages(&g, head, &tail, &[], None).await?;
        let mut checks = vec![self.cmp_ep(ep)]; when!(let Some(id) = lid => checks.push(cmp_lease(self.keys.claim(), id)));
        super::managed::session_guards(&self.cfg, self.member_lease_id.load(ACQ), &mut checks);
        let anchors_now = g.snapshot_anchors();
        let ops = if *en {
            vec![
                put_op(self.keys.voters(), enc_vec(&Active { epoch: ep, members: g.members, anchors: Some(anchors_now), max_anchored_seq: g.indexed() })?),
                put_op(self.keys.anchors(), enc_vec(&anchors_now)?),
            ]
        } else { vec![TxnOp::delete(self.keys.voters(), None), TxnOp::delete(self.keys.anchors(), None)] };
        self.txn_fenced(checks, ops, "activate voters").await?; if *en {
            let o = GetOptions::new().with_range(self.keys.pend(u64::MAX)).with_limit(1).with_keys_only();
            let old = self.get(self.keys.pend(0), Some(o), "oldest pending WAL").await?; let floor = match old.kvs().first() {
                Some(kv) => std::str::from_utf8(kv.key()).ok().and_then(|s| s.rsplit('/').next()?.parse().ok())
                    .ok_or_else(|| cor("invalid pending WAL key"))?,
                None => g.indexed().saturating_add(1),
            }; self.archive_cursor.store(floor, REL); self.voters.set(g).map_err(|_| E::WriterFenced)?;
        }
        Ok(())
    }
    async fn index_pages(&self, g: &Group, base: u64, data: &[B], packed: &[Wref], barrier: Option<i64>) -> R<bool> {
        let mut off = 0; while off < data.len() {
            let arch = off < packed.len(); let stop = pick!(arch => packed.len() ; data.len());
            let (mut cmps, mut ops, mut es) = (self.cmp_ep_and_lease(g.epoch()), vec![], vec![]); let (mut bytes, mut head) = (0usize, vec![]);
            let mut uploaded_orphans = Vec::new(); for raw in data[off..stop].iter().take(PAGE) {
                brk_if!(!arch && !es.is_empty() && bytes + raw.len() > 1 << 20); let seq = base + off as u64 + es.len() as u64 + 1;
                let (r, inline_etcd) = if arch { (packed[off + es.len()].clone(), false) } else {
                    let h = WalSegment::peek_header(raw)?; let d = Some(blob_digest(raw)); if raw.len() > MAX_ENTRY_BYTES {
                        // Phase 0.5: Large voter batches (>64 KiB ..= 4 MiB) never stuff raw bytes
                        // into etcd; upload directly to S3 and index only the compact Wref.
                        let p = crate::wal::epoch_wal_path_unique(h.writer_epoch, seq); self.store.put(&p, raw.clone()).await?;
                        uploaded_orphans.push(p.clone());
                        (Wref::new(h.wal_seq, h.writer_epoch, h.max_ts, h.commit_unix_ms, p, h.is_fence_marker, d), false)
                    } else {
                        let p = replicated::pending_path(h.writer_epoch, seq);
                        (Wref::new(h.wal_seq, h.writer_epoch, h.max_ts, h.commit_unix_ms, p, h.is_fence_marker, d), true)
                    }
                }; let bad = r.wal_seq != seq || r.is_fence_marker || r.writer_epoch > g.epoch();
                bail_if!(bad, cor(format!("invalid direct WAL {seq}"))); head = enc_vec(&r)?;
                let (key, pay) = (self.keys.wl(seq), self.keys.pend(seq)); cmps.extend([cmp_absent(&key[..]), cmp_absent(&pay[..])]);
                when!(inline_etcd => ops.push(put_op(pay, raw.to_vec()))); ops.push(put_op(key, head.clone()));
                bytes += if inline_etcd { raw.len() } else { head.len() }; es.push(r);
            }
            ops.push(self.wal_head_put(es.last().map_or(base, |r| r.wal_seq), head));
            ops.push(put_op(self.keys.anchors(), enc_vec(&g.snapshot_anchors())?));
            let last = barrier.filter(|_| off + es.len() == data.len());
            when!(let Some(rev) = last => ops.push(put_op(self.keys.rt(), rev.to_string()))); let txn = Txn::new().when(cmps).and_then(ops)
                .or_else([get_op(self.keys.ep()), get_op(self.keys.wh())]);
            let resp = self.txn(txn, "index voter prefix").await?;
            if !resp.succeeded() && !uploaded_orphans.is_empty() { for p in uploaded_orphans { let _ = self.store.delete(&p).await; } }
            let pub_p = arch && resp.succeeded(); let count = if resp.succeeded() { es.len() } else {
                let (cur, slot) = parse_or_else(&resp); bail_if!(cur != g.epoch(), E::WriterFenced);
                let last = dec_json::<Wref>(&slot.ok_or(E::WriterFenced)?.1)?.wal_seq; let mut m = 0; for r in &es {
                    brk_if!(r.wal_seq > last); let act = self.get_wal_ref(r.wal_seq).await?.ok_or(E::WriterFenced)?;
                    bail_if!(!wal_ref_matches(&act, r, r.writer_epoch), E::WriterFenced); m += 1;
                }
                bail_if!(m == 0, E::WriterFenced); m
            }; off += count; g.indexed_through(base + off as u64)?;
            when!(pub_p => _ = self.archive_cursor.compare_exchange(es[0].wal_seq, base + off as u64 + 1, AR, ACQ));
            ret_if!(last.is_some() && resp.succeeded(), Ok(true));
        }
        Ok(false)
    }
    async fn publish_confirmed(&self, g: &Group, rev: i64) -> R<bool> {
        let through = g.committed(); let (base, data) = g.prefix(through);
        ret_if!(data.is_empty(), Ok(false)); let (mut arch, mut has_large) = (Archive::default(), false); for (i, raw) in data.iter().enumerate() {
            let h = WalSegment::peek_header(raw)?; let bad = h.writer_epoch != g.epoch() || h.wal_seq != base + i as u64 + 1 || h.is_fence_marker;
            bail_if!(bad, cor("invalid confirmed voter prefix")); brk_if!(!arch.accepts_header(&h, raw.len()));
            has_large |= raw.len() > MAX_ENTRY_BYTES; arch.push_header(&h, raw);
        }
        let (path, body, refs) = arch.finish()?; let put = self.store.put(&path, body);
        let put_tmo = ms(if has_large { 3_000 } else { 1_500 }); let ok = tokio::time::timeout(put_tmo, put).await.is_ok_and(|r| r.is_ok());
        if !ok && let Ok(permit) = self.del_sem.clone().try_acquire_owned() {
            let st = self.store.clone(); tokio::spawn(async move { let _p = permit; let _ = st.delete(&path).await; });
        }
        let _g = g.publish.lock().await; let idx = g.indexed(); ret_if!(idx >= through, Ok(false)); let skip = (idx - base) as usize;
        let pk = pick!(ok => refs.get(skip..).unwrap_or_default() ; &[]); self.index_pages(g, idx, &data[skip..], pk, Some(rev)).await
    }
    }
}
#[cfg(test)]
use { Ec as EtcdConfig, Ocfg as ObjectStoreConfig, Osc as ObjectStoreClient, Wref as WalEntryRef, std::sync::atomic::Ordering };
#[cfg(test)]
#[tokio::test]
#[ignore = "requires a live etcd endpoint in SIMPLEDB_TEST_ETCD_ENDPOINTS"]
async fn live_pack_retry_preserves_pending_predecessor_and_excludes_unconfirmed_tail() {
    check_pack_retry(1).await; check_pack_retry(PAGE as u64 + 2).await;
}

#[cfg(test)]
async fn check_pack_retry(end: u64) {
    use crate::coord::ReplicatedWal;
    use crate::wal::TxnWalRecord;
    let cfg = EtcdConfig {
        endpoints: std::env::var("SIMPLEDB_TEST_ETCD_ENDPOINTS").unwrap().split(',').map(str::to_owned).collect(),
        prefix: format!("/test-voter-pack-{}", ulid::Ulid::new()),..Default::default()
    }; let (ns, store) = (format!("{}/", cfg.prefix), ObjectStoreClient::new(&ObjectStoreConfig::Memory).unwrap());
    let backend = EtcdMetadataBackend::connect(cfg, store.clone()).await.unwrap();
    let (manifest, _) = backend.open_and_fence_manifest(0, None).await.unwrap(); let epoch = manifest.writer_epoch;
    let group = Group::test_group(epoch, [end, end, 0]); for seq in 1..=end + 1 {
        let raw = WalSegment {
            writer_epoch: epoch, wal_seq: seq, min_ts: seq, max_ts: seq, commit_unix_ms: seq, is_fence_marker: false,
            records: vec![TxnWalRecord { commit_ts: seq, tenant_id: 1, ops: vec![] }], dropped_tenants: vec![], required_manifest_id: 0,
        }.encode().unwrap(); if seq == 1 {
            backend.replicate(
                    &WalEntryRef {
                        wal_seq: seq, writer_epoch: epoch, max_ts: seq, commit_unix_ms: seq,
                        object_path: String::new(), is_fence_marker: false, content_digest: None,
                    }, raw.clone(), epoch,
                ).await.unwrap();
        }
        assert!(group.stage(epoch, seq, raw).unwrap()); if seq <= end { group.confirm(seq).await.unwrap(); }
    }
    backend.archive_cursor.store(1, Ordering::Release); assert!(backend.voters.set(group).is_ok()); backend.checkpoint_voters(epoch).await.unwrap();
    // A collision on the last page requires a separate fenced barrier.
    // A successful last page can publish both in the same revision.
    let (head, barrier) = get_pair(&backend.client.active(), backend.keys.wh(), backend.keys.rt(), "test barrier").await
    .unwrap(); let revision = head.kvs()[0].mod_revision();
    if end == 1 { assert!(barrier.kvs()[0].mod_revision() > revision); } else { assert_eq!(barrier.kvs()[0].mod_revision(), revision); }
    // With no new confirmed entry a PITR waiter must still see progress.
    backend.checkpoint_voters(epoch).await.unwrap();
    let (head, barrier) = get_pair(&backend.client.active(), backend.keys.wh(), backend.keys.rt(), "idle barrier").await
    .unwrap(); assert_eq!(head.kvs()[0].mod_revision(), revision);
    assert!(barrier.kvs()[0].mod_revision() > revision); assert!(barrier.kvs()[0].value_str().unwrap().parse::<i64>().unwrap() >= revision);
    let pending = backend.get_wal_ref(1).await.unwrap().unwrap(); assert_eq!(pending.object_path, replicated::pending_path(epoch, 1));
    let refs = backend.list_wal_refs_after(1).await.unwrap(); assert_eq!(refs.len() as u64, end - 1); for (off, e) in refs.iter().enumerate() {
        assert!(e.object_path.contains(".wpack#")); let raw = store.get_wal(&e.object_path).await.unwrap().unwrap();
        assert_eq!(WalSegment::decode(&raw).unwrap().wal_seq, off as u64 + 2); assert_eq!(e.content_digest, Some(crate::coord::blob_digest(&raw)));
    }
    assert_eq!(backend.metadata_heads().await.unwrap().unwrap().1, end);
    let probe = WalEntryRef { wal_seq: end + replicated::MAX_PENDING,..pending.clone() }; let payload = backend
        .read_pending(1, &pending.object_path).await.unwrap().unwrap();
    assert!(!backend.can_stage(&probe, &payload)); assert_eq!(backend.archive(epoch).await.unwrap().archived, 1);
    assert!(backend.can_stage(&probe, &payload)); assert_eq!(backend.archive(epoch).await.unwrap().archived, 0);
    assert!(backend.get_wal_ref(end + 1).await.unwrap().is_none()); assert_eq!(backend.voters.get().unwrap().indexed(), end); backend.client
        .active().delete(ns, Some(DeleteOptions::new().with_prefix())).await.unwrap();
}
