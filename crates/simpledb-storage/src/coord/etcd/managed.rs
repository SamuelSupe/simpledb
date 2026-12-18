//! A process lease authorizes a member to run. The separate LS lease authorizes a
//! particular primary term. Check both in the transaction that changes ownership.
use super::*;
use simpledb_common::cluster::{
    ManagedHandoffLease, ManagedInitState, ManagedNodeRegistration, ManagedPlacementRecord,
    STORAGE_MARKER, derive_ls_url,
};

pub(super) fn key(cfg: &Ec, suffix: &str) -> String {
    format!("{}/_global/ha/{suffix}", cfg.prefix.trim_end_matches('/'))
}

fn placement_key(cfg: &Ec) -> String {
    key(cfg, &format!("placement/{}", cfg.cell_id))
}

pub(super) fn session_guards(cfg: &Ec, id: i64, cmps: &mut Vec<Compare>) {
    if let Some(s) = &cfg.managed {
        cmps.push(cmp_mod(key(cfg, "storage"), s.binding_revision));
        cmps.push(cmp_lease(key(cfg, &format!("nodes/{}", s.node_id)), id));
    }
}

pub(super) fn session_id(cfg: &Ec) -> R<i64> {
    cfg.managed
        .as_ref()
        .map_or(Ok(0), |s| s.claim_lease_id().ok_or(E::WriterFenced))
}

impl EtcdLeaseBackend {
    pub(super) async fn check_member(
        &self,
        record: &Lr,
        id: i64,
        cmps: &mut Vec<Compare>,
    ) -> R<bool> {
        let cfg = &self.cfg;
        let pk = placement_key(cfg);
        let Some(session) = &cfg.managed else {
            cmps.push(cmp_absent(pk));
            return Ok(true);
        };
        if id == 0 || session.claim_lease_id() != Some(id) || session.node_id != record.leader_id {
            return Ok(false);
        }
        let nk = key(cfg, &format!("nodes/{}", session.node_id));
        let hk = key(cfg, &format!("handoff/{}", cfg.cell_id));
        let reads = [
            get_op(pk.as_str()),
            get_op(nk.as_str()),
            get_op(hk.as_str()),
            get_op(self.keys.wh()),
        ];
        let resp = etcd_txn(
            &self.client.active(),
            Txn::new().and_then(reads),
            "verify candidate",
        )
        .await?;
        let ops = resp.op_responses();
        let [TGet(placement), TGet(node), TGet(handoff), TGet(wal)] = ops.as_slice() else {
            return Err(sto("incomplete candidate check"));
        };
        let (Some(p), Some(n)) = (placement.kvs().first(), node.kvs().first()) else {
            return Ok(false);
        };
        let pl: ManagedPlacementRecord = dec_json(p.value())?;
        let reg: ManagedNodeRegistration = dec_json(n.value())?;
        if pl.ls_id != cfg.cell_id
            || !pl.is_eligible_member(&session.node_id)
            || reg.boot_id != session.boot_id
            || reg.maintenance
            || n.lease() != id
            || reg.node_id != session.node_id
            || derive_ls_url(&reg.origin, &cfg.cell_id) != record.advertise_url
        {
            return Ok(false);
        }
        if let Some(kv) = handoff.kvs().first() {
            let h: ManagedHandoffLease = dec_json(kv.value())?;
            if h.ls_id != cfg.cell_id
                || h.to_node_id != reg.node_id
                || h.target_boot_id != reg.boot_id
                || h.placement_version != pl.placement_version
                || h.source_term >= record.term
            {
                return Ok(false);
            }
            // Check the drained boundary both at claim and at publication. A stale
            // standby observation alone cannot certify a safe takeover.
            let Some(head) = kv_json::<Wref>(wal)? else {
                return Ok(false);
            };
            if head.wal_seq < h.min_wal_seq || head.max_ts < h.min_lsn {
                return Ok(false);
            }
            cmps.push(cmp_mod(self.keys.wh(), wal.kvs()[0].mod_revision()));
            cmps.push(cmp_mod(hk, kv.mod_revision()));
        } else {
            cmps.push(cmp_absent(hk));
        }
        session_guards(cfg, id, cmps);
        cmps.extend([cmp_mod(pk, p.mod_revision()), cmp_mod(nk, n.mod_revision())]);
        Ok(true)
    }
}

impl EtcdMetadataBackend {
    pub(super) async fn verify_marker(cfg: &Ec, store: &Osc) -> R<()> {
        if let Some(s) = &cfg.managed {
            let marker = s.markers.get(&cfg.cell_id).ok_or(E::WriterFenced)?;
            if store.get(STORAGE_MARKER).await?.as_deref() != Some(marker.as_slice()) {
                return Err(cor(format!(
                    "wrong or missing storage marker for {}",
                    cfg.cell_id
                )));
            }
        }
        Ok(())
    }

    /// A contiguous prefix alone does not prove recovery reached the committed tail.
    /// Archiving can replace the object path without changing the WAL identity.
    pub(super) async fn verify_managed_history(
        &self,
        head: &Mref,
        manifest: &Mf,
        refs: &[Wref],
    ) -> R<i64> {
        if head.content_digest.is_none()
            || manifest.manifest_id != head.manifest_id
            || manifest.writer_epoch != head.writer_epoch
            || manifest.lease_term != head.lease_term
            || manifest.last_flushed_wal_seq != head.last_flushed_wal_seq
            || manifest.last_flushed_ts != head.last_flushed_ts
        {
            return Err(cor("inconsistent managed Manifest head"));
        }
        let mut seq = manifest.last_flushed_wal_seq;
        for w in refs {
            if seq.checked_add(1) != Some(w.wal_seq)
                || w.content_digest.is_none()
                || w.writer_epoch > head.writer_epoch
            {
                return Err(cor(format!("invalid managed WAL after seq {seq}")));
            }
            seq = w.wal_seq;
        }
        let response = self.get(self.keys.wh(), None, "managed WAL head").await?;
        let Some(tail) = kv_json::<Wref>(&response)? else {
            // Initial election can be interrupted before its first fence marker.
            if seq == 0 && manifest.epoch_wal_history.is_empty() && head.last_flushed_ts == 0 {
                return Ok(0);
            }
            return Err(cor("missing managed WAL head"));
        };
        if tail.wal_seq != seq
            || refs.last().is_some_and(|w| {
                w.content_digest != tail.content_digest
                    || w.max_ts != tail.max_ts
                    || w.writer_epoch != tail.writer_epoch
            })
        {
            return Err(cor(format!(
                "managed WAL index ends at {seq}, head is {}",
                tail.wal_seq
            )));
        }
        Ok(response.kvs()[0].mod_revision())
    }

    /// Read-only upgrade preflight. Verify every live SST exists, and read and
    /// checksum the unflushed WAL, including pending entries still held in etcd.
    pub async fn verify_offline_history(&self, head: &Mref) -> R<i64> {
        use futures::StreamExt;
        let manifest = self.load_mref(head).await?;
        let refs = self
            .list_wal_refs_after(manifest.last_flushed_wal_seq)
            .await?;
        let revision = self.verify_managed_history(head, &manifest, &refs).await?;
        if revision == 0 {
            return Err(cor("legacy deployment has no committed WAL head"));
        }
        for sst in manifest
            .l0_ssts
            .iter()
            .chain(manifest.levels.iter().flatten())
        {
            if !self.store.exists(&sst.path).await? {
                return Err(cor(format!("missing legacy SST {}", sst.path)));
            }
        }
        let mut reads = crate::wal_archive::ordered_reads(&self.store, self, &refs);
        while let Some(read) = reads.next().await {
            let (w, data) = read?;
            let raw = data.ok_or_else(|| cor(format!("missing legacy WAL {}", w.wal_seq)))?;
            let segment = crate::engine::decode_checked_wal(&raw, w.wal_seq, w.content_digest)?;
            if segment.writer_epoch != w.writer_epoch
                || segment.max_ts != w.max_ts
                || segment.required_manifest_id > manifest.manifest_id
            {
                return Err(cor(format!("inconsistent legacy WAL {}", w.wal_seq)));
            }
        }
        Ok(revision)
    }

    /// A lost head after initialization must never select the empty-Manifest branch.
    pub(super) async fn guard_open(
        &self,
        has_head: bool,
        id: i64,
        cmps: &mut Vec<Compare>,
        ops: &mut Vec<TxnOp>,
    ) -> R<()> {
        let pk = placement_key(&self.cfg);
        let Some(s) = &self.cfg.managed else {
            cmps.push(cmp_absent(pk));
            return Ok(());
        };
        session_guards(&self.cfg, id, cmps);
        let resp = self.get(pk.as_str(), None, "managed placement").await?;
        let kv = resp.kvs().first().ok_or(E::WriterFenced)?;
        let mut pl: ManagedPlacementRecord = dec_json(kv.value())?;
        if !pl.is_eligible_member(&s.node_id) || pl.ls_id != self.cfg.cell_id {
            return Err(E::WriterFenced);
        }
        if (pl.init_state == ManagedInitState::Ready) != has_head {
            return Err(cor(
                "managed initialization state does not match Manifest head",
            ));
        }
        cmps.push(cmp_mod(pk.as_str(), kv.mod_revision()));
        if !has_head {
            cmps.push(cmp_absent(self.keys.mh()));
            cmps.push(cmp_absent(self.keys.wh()));
            cmps.push(cmp_absent(self.keys.wl_pfx()).with_prefix());
            cmps.push(cmp_absent(self.keys.ml_pfx()).with_prefix());
            if pl.init_state == ManagedInitState::New {
                cmps.push(cmp_absent(self.keys.ep()));
                pl.init_state = ManagedInitState::Initializing;
                ops.push(put_op(pk, enc_vec(&pl)?));
            }
        }
        Ok(())
    }

    /// The first Manifest and Ready become visible at the same etcd revision.
    pub(super) async fn finish_init(&self, cmps: &mut Vec<Compare>, ops: &mut Vec<TxnOp>) -> R<()> {
        let pk = placement_key(&self.cfg);
        let r = self
            .get(pk.as_str(), None, "initializing placement")
            .await?;
        let kv = r.kvs().first().ok_or(E::WriterFenced)?;
        let mut pl: ManagedPlacementRecord = dec_json(kv.value())?;
        if pl.init_state != ManagedInitState::Initializing {
            return Err(cor("refusing to recreate a missing managed Manifest"));
        }
        pl.init_state = ManagedInitState::Ready;
        cmps.push(cmp_mod(pk.as_str(), kv.mod_revision()));
        ops.push(put_op(pk, enc_vec(&pl)?));
        Ok(())
    }
}
