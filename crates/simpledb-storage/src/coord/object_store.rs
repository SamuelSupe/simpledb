use crate::coord::{
    ClaimedLease as Cl, LeaseBackend, LeaseWatchEvent, ManifestEntryRef as Mref,
    MetadataCommitBackend, WalEntryRef as Wref,
};
use crate::lease::{LeaseCoordinator, LeaseRecord as Lr};
use crate::manifest::{Manifest as Mf, load_latest_manifest, manifest_path, parse_manifest_id};
use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use crate::{
    load_parallel,
    wal::{parse_wal_seq, wal_path},
};
use async_trait::async_trait;
use tokio::sync::{mpsc, watch};

pub type ObjectStoreLeaseBackend = LeaseCoordinator;
#[async_trait]
impl LeaseBackend for LeaseCoordinator {
    async fn try_claim_term_only(&self, l: String, u: String, e: Epoch, ttl: u64) -> R<Option<Cl>> {
        let t = Instant::now();
        let r = Self::try_claim_term_only(self, l, u, e, ttl).await?;
        Ok(r.map(|record| Cl {
            record,
            backend_lease_id: None,
            claimed_at: t,
        }))
    }
    async fn try_claim_term_after(
        &self,
        exp: u64,
        l: String,
        u: String,
        e: Epoch,
        ttl: u64,
    ) -> R<Option<Cl>> {
        ret_if!(self.latest_claimed_term().await? != exp, Ok(None));
        let t = Instant::now();
        let next_term = exp
            .checked_add(1)
            .ok_or_else(|| cor("u64 sequence overflow"))?;
        let r = Self::try_claim_specific_term(self, next_term, l, u, e, ttl).await?;
        Ok(r.map(|record| Cl {
            record,
            backend_lease_id: None,
            claimed_at: t,
        }))
    }
    async fn publish_lease(&self, c: &mut Cl) -> R<bool> {
        let t = Instant::now();
        c.record.lease_seq = c.record.lease_seq.max(2);
        let ok = Self::publish_lease(self, &c.record).await?;
        when!(ok => c.claimed_at = t);
        Ok(ok)
    }
    async fn renew_lease(&self, c: &mut Cl, ep: Epoch) -> R<bool> {
        Self::renew_lease(self, &mut c.record, ep).await
    }
    async fn revoke_lease(&self, _: &Cl) -> R<()> {
        Ok(())
    }
    async fn read_published_lease(&self) -> R<Option<Lr>> {
        Self::read_published_lease(self).await
    }
    async fn read_lease(&self) -> R<Option<Lr>> {
        Self::read_lease(self).await
    }
    async fn watch_published_lease(
        &self,
        mut srx: watch::Receiver<bool>,
    ) -> R<watch::Receiver<Option<Lr>>> {
        let (tx, rx) = watch::channel(Self::read_published_lease(self).await.ok().flatten());
        let coord = self.clone();
        tokio::spawn(async move {
            let mut tk = tokio::time::interval(ms(250));
            tk.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tokio::select! {
                    r = srx.changed() => brk_if!(r.is_err() || *srx.borrow()),
                    _ = tk.tick() => {
                        if let Ok(n) = Self::read_published_lease(&coord).await
                            && *tx.borrow() != n
                        {
                            let _ = tx.send(n);
                        }
                    }
                }
            }
        });
        Ok(rx)
    }
    async fn subscribe_failover_trigger(
        &self,
        _: watch::Receiver<bool>,
    ) -> R<Option<mpsc::Receiver<LeaseWatchEvent>>> {
        Ok(None)
    }
}
#[derive(Clone)]
pub struct ObjectStoreMetadataBackend(Osc);
impl ObjectStoreMetadataBackend {
    def_fns! {
        pub fn new(store: Osc) -> Self { Self(store) }
        async fn idem(&self, r: Result<(), Cpe>, p: &str, enc: &B) -> Result<(), Cpe> {
            match r {
                Ok(()) => Ok(()),
                Err(Cpe::AlreadyExists) if matches!(self.0.get(p).await, Ok(Some(ex)) if ex == *enc) => Ok(()),
                Err(e) => Err(e),
            }
        }
    }
}
#[async_trait]
impl MetadataCommitBackend for ObjectStoreMetadataBackend {
    async fn load_latest_manifest(&self) -> R<Option<Mf>> {
        load_latest_manifest(&self.0).await
    }
    async fn open_and_fence_manifest(&self, term: u64, _: Option<i64>) -> R<(Mf, u64)> {
        for _ in 0..8 {
            let m = match load_latest_manifest(&self.0).await? {
                None => {
                    let mut m = Mf::initial();
                    m.lease_term = term;
                    m
                }
                Some(mut p) => {
                    bail_if!(p.lease_term > 0 && term < p.lease_term, E::WriterFenced);
                    p.prev_manifest_path = Some(manifest_path(p.manifest_id));
                    (p.manifest_id, p.writer_epoch, p.lease_term) = (
                        p.manifest_id
                            .checked_add(1)
                            .ok_or_else(|| cor("u64 sequence overflow"))?,
                        p.writer_epoch
                            .checked_add(1)
                            .ok_or_else(|| cor("u64 sequence overflow"))?,
                        p.lease_term.max(term),
                    );
                    p
                }
            };
            match self
                .0
                .put_if_not_exists(&manifest_path(m.manifest_id), m.encode()?)
                .await
            {
                Ok(()) => return Ok((m, 0)),
                Err(Cpe::AlreadyExists) => continue,
                Err(Cpe::Other(e)) => return Err(e),
            }
        }
        Err(E::WriterFenced)
    }
    async fn commit_manifest(&self, next: &Mf, _: Epoch, _: u64) -> Result<u64, Cpe> {
        let (p, enc) = (
            manifest_path(next.manifest_id),
            next.encode().map_err(Cpe::Other)?,
        );
        self.idem(self.0.put_if_not_exists(&p, enc.clone()).await, &p, &enc)
            .await?;
        Ok(0)
    }
    async fn load_latest_manifest_after(&self, after: u64) -> R<Option<Mf>> {
        let next1 = after
            .checked_add(1)
            .ok_or_else(|| cor("u64 sequence overflow"))?;
        let r1 = some_or!(self.0.get(&manifest_path(next1)).await? => return Ok(None));
        let m1 = Mf::decode(&r1)?;
        let next2 = m1
            .manifest_id
            .checked_add(1)
            .ok_or_else(|| cor("u64 sequence overflow"))?;
        let r2 = some_or!(self.0.get(&manifest_path(next2)).await? => return Ok(Some(m1)));
        let m2 = Mf::decode(&r2)?;
        let next3 = m2
            .manifest_id
            .checked_add(1)
            .ok_or_else(|| cor("u64 sequence overflow"))?;
        ret_if!(
            self.0.get(&manifest_path(next3)).await?.is_none(),
            Ok(Some(m2))
        );
        let latest = load_latest_manifest(&self.0).await?;
        Ok(latest.filter(|m| m.manifest_id > after).or(Some(m2)))
    }
    async fn list_manifest_refs(&self) -> R<Vec<Mref>> {
        let mut items: Vec<_> = self
            .0
            .list_prefix("manifest/")
            .await?
            .into_iter()
            .filter_map(|p| parse_manifest_id(&p).map(|id| (id, p)))
            .collect();
        items.sort_by_key(|x| x.0);
        load_parallel(items, 16, |(id, p)| {
            let s = self.0.clone();
            async move {
                s.get(&p)
                    .await?
                    .map(|r| Ok(Mref::from_manifest(id, &Mf::decode(&r)?, p, None)))
                    .transpose()
            }
        })
        .await
    }
    async fn commit_wal_segment(&self, seg: &Wref, enc: B, _: Epoch) -> Result<(), Cpe> {
        self.idem(
            self.0.put_wal(seg, enc.clone()).await,
            &seg.object_path,
            &enc,
        )
        .await
    }
    async fn list_wal_refs_after(&self, after: u64) -> R<Vec<Wref>> {
        let mut seqs: Vec<_> = self
            .0
            .list_prefix("wal/")
            .await?
            .into_iter()
            .filter_map(|p| parse_wal_seq(&p).filter(|&s| s > after).map(|s| (s, p)))
            .collect();
        seqs.sort_by_key(|x| x.0);
        Ok(seqs.into_iter().map(|(s, p)| Wref::bare(s, p)).collect())
    }
    async fn get_wal_ref(&self, seq: u64) -> R<Option<Wref>> {
        let p = wal_path(seq);
        Ok(self.0.get(&p).await?.map(|_| Wref::bare(seq, p)))
    }
    async fn prune_wal_index_le(&self, max_seq: u64, _: Epoch) -> R<()> {
        self.0.prune_local_wal(max_seq).await
    }
}
