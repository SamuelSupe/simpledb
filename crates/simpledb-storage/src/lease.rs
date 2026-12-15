use crate::prelude::*;
use crate::store::{ConditionalPutError as Cpe, ObjectStoreClient as Osc};
use serde::{Deserialize, Serialize};
use simpledb_common::{dec_json, enc_json};

const LEASE_PATH: &str = "leader/lease.json";
def_fns! {
    pub fn term_claim_path(term: u64) -> String { format!("leader/term_{term:020}.json") }
    pub fn term_lease_path(term: u64) -> String { format!("leader/lease_term_{term:020}.json") }
    pub fn parse_term_claim(path: &str) -> Option<u64> { path.rsplit('/').next()?.strip_prefix("term_")?.strip_suffix(".json")?.parse().ok() }
}
def_struct! {
    #[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
    pub struct LeaseRecord {
        pub term: u64, pub lease_seq: u64, pub leader_id: String,
        pub advertise_url: String, pub writer_epoch: Epoch, pub ttl_ms: u64,
    }
}
#[derive(Clone)]
pub struct LeaseCoordinator(Osc);
impl LeaseCoordinator {
    def_fns! {
        pub fn new(store: Osc) -> Self { Self(store) }
        async fn has_next(&self, term: u64) -> R<bool> { Ok(self.0.get(&term_claim_path(term + 1)).await?.is_some()) }
        async fn get_rec(&self, path: &str) -> R<Option<LeaseRecord>> { self.0.get(path).await?.map(|r| dec_json(&r)).transpose() }
        pub async fn latest_claimed_term(&self) -> R<u64> { Ok(self.0.list_prefix("leader/").await?.iter().filter_map(|p| parse_term_claim(p)).max().unwrap_or(0)) }
        pub async fn try_claim_specific_term(&self, term: u64, leader_id: String, advertise_url: String, writer_epoch: Epoch, ttl: u64) -> R<Option<LeaseRecord>> {
            let r = LeaseRecord { term, lease_seq: 1, leader_id, advertise_url, writer_epoch, ttl_ms: ttl.max(600) };
            match self.0.put_if_not_exists(&term_claim_path(term), enc_json(&r)?).await {
                Ok(()) => Ok(Some(r)), Err(Cpe::AlreadyExists) => Ok(None), Err(Cpe::Other(e)) => Err(e),
            }
        }
        pub async fn try_claim_term_only(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<LeaseRecord>> {
            self.try_claim_specific_term(self.latest_claimed_term().await? + 1, lid, url, ep, ttl).await
        }
        pub async fn try_claim_next_term(&self, lid: String, url: String, ep: Epoch, ttl: u64) -> R<Option<LeaseRecord>> {
            let r = some_or!(self.try_claim_term_only(lid, url, ep, ttl).await? => return Ok(None));
            Ok(self.publish_lease(&r).await?.then_some(r))
        }
        pub async fn publish_lease(&self, rec: &LeaseRecord) -> R<bool> {
            ret_if!(self.has_next(rec.term).await?, Ok(false));
            let raw = enc_json(rec)?;
            self.0.put(&term_lease_path(rec.term), raw.clone()).await?;
            ret_if!(self.has_next(rec.term).await?, Ok(false));
            let _ = self.0.put(LEASE_PATH, raw).await;
            Ok(true)
        }
        pub async fn renew_lease(&self, rec: &mut LeaseRecord, ep: Epoch) -> R<bool> {
            ret_if!(self.has_next(rec.term).await?, Ok(false));
            (rec.lease_seq, rec.writer_epoch) = (rec.lease_seq + 1, ep);
            self.publish_lease(rec).await
        }
    }
    pub async fn read_published_lease(&self) -> R<Option<LeaseRecord>> {
        let lat = self.latest_claimed_term().await?;
        if lat > 0
            && let Some(r) = self.get_rec(&term_lease_path(lat)).await?
            && r.term == lat
        {
            return Ok(Some(r));
        }
        let r = some_or!(self.get_rec(LEASE_PATH).await? => return Ok(None));
        Ok((r.term >= lat && !self.has_next(r.term).await?).then_some(r))
    }
    pub async fn read_lease(&self) -> R<Option<LeaseRecord>> {
        let lat = self.latest_claimed_term().await?;
        if lat > 0 {
            for p in [term_lease_path(lat), term_claim_path(lat)] {
                when!(let Some(r) = self.get_rec(&p).await? => return Ok(Some(r)));
            }
        }
        let mut r = some_or!(self.get_rec(LEASE_PATH).await? => return Ok(None));
        while let Some(raw) = self.0.get(&term_claim_path(r.term + 1)).await? {
            r = ok_or!(serde_json::from_slice(&raw) => break);
        }
        Ok(Some(r))
    }
}
