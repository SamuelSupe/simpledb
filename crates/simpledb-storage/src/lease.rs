use crate::store::{ConditionalPutError, ObjectStoreClient};
use serde::{Deserialize, Serialize};
use simpledb_common::{DbResult, Epoch, dec_json, enc_json};
const LEASE_PATH: &str = "leader/lease.json";
pub fn term_claim_path(term: u64) -> String {
    format!("leader/term_{term:020}.json")
}
pub fn term_lease_path(term: u64) -> String {
    format!("leader/lease_term_{term:020}.json")
}
pub fn parse_term_claim(path: &str) -> Option<u64> {
    path.rsplit('/')
        .next()?
        .strip_prefix("term_")?
        .strip_suffix(".json")?
        .parse()
        .ok()
}
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LeaseRecord {
    pub term: u64,
    pub lease_seq: u64,
    pub leader_id: String,
    pub advertise_url: String,
    pub writer_epoch: Epoch,
    pub ttl_ms: u64,
}
#[derive(Clone)]
pub struct LeaseCoordinator {
    store: ObjectStoreClient,
}
impl LeaseCoordinator {
    pub fn new(store: ObjectStoreClient) -> Self {
        Self { store }
    }
    pub async fn latest_claimed_term(&self) -> DbResult<u64> {
        Ok(self
            .store
            .list_prefix("leader/")
            .await?
            .iter()
            .filter_map(|p| parse_term_claim(p))
            .max()
            .unwrap_or(0))
    }
    pub async fn read_published_lease(&self) -> DbResult<Option<LeaseRecord>> {
        let latest = self.latest_claimed_term().await?;
        if latest > 0
            && let Some(raw) = self.store.get(&term_lease_path(latest)).await?
        {
            let rec: LeaseRecord = dec_json(&raw)?;
            if rec.term == latest {
                return Ok(Some(rec));
            }
        }
        let Some(raw) = self.store.get(LEASE_PATH).await? else {
            return Ok(None);
        };
        let rec: LeaseRecord = dec_json(&raw)?;
        if rec.term < latest
            || self
                .store
                .get(&term_claim_path(rec.term + 1))
                .await?
                .is_some()
        {
            Ok(None)
        } else {
            Ok(Some(rec))
        }
    }
    pub async fn read_lease(&self) -> DbResult<Option<LeaseRecord>> {
        let latest = self.latest_claimed_term().await?;
        if latest > 0 {
            if let Some(raw) = self.store.get(&term_lease_path(latest)).await? {
                return Ok(Some(dec_json(&raw)?));
            }
            if let Some(raw) = self.store.get(&term_claim_path(latest)).await? {
                return Ok(Some(dec_json(&raw)?));
            }
        }
        let Some(raw) = self.store.get(LEASE_PATH).await? else {
            return Ok(None);
        };
        let mut rec: LeaseRecord = dec_json(&raw)?;
        while let Some(newer_raw) = self.store.get(&term_claim_path(rec.term + 1)).await? {
            if let Ok(newer) = serde_json::from_slice::<LeaseRecord>(&newer_raw) {
                rec = newer;
            } else {
                break;
            }
        }
        Ok(Some(rec))
    }
    pub async fn try_claim_specific_term(
        &self,
        term: u64,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<LeaseRecord>> {
        let rec = LeaseRecord {
            term,
            lease_seq: 1,
            leader_id,
            advertise_url,
            writer_epoch,
            ttl_ms: ttl_ms.max(600),
        };
        match self
            .store
            .put_if_not_exists(&term_claim_path(term), enc_json(&rec)?)
            .await
        {
            Ok(()) => Ok(Some(rec)),
            Err(ConditionalPutError::AlreadyExists) => Ok(None),
            Err(ConditionalPutError::Other(e)) => Err(e),
        }
    }
    pub async fn try_claim_term_only(
        &self,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<LeaseRecord>> {
        let next_term = self.latest_claimed_term().await? + 1;
        self.try_claim_specific_term(next_term, leader_id, advertise_url, writer_epoch, ttl_ms)
            .await
    }
    pub async fn try_claim_next_term(
        &self,
        leader_id: String,
        advertise_url: String,
        writer_epoch: Epoch,
        ttl_ms: u64,
    ) -> DbResult<Option<LeaseRecord>> {
        let Some(rec) = self
            .try_claim_term_only(leader_id, advertise_url, writer_epoch, ttl_ms)
            .await?
        else {
            return Ok(None);
        };
        Ok(self.publish_lease(&rec).await?.then_some(rec))
    }
    pub async fn publish_lease(&self, rec: &LeaseRecord) -> DbResult<bool> {
        if self
            .store
            .get(&term_claim_path(rec.term + 1))
            .await?
            .is_some()
        {
            return Ok(false);
        }
        let payload = enc_json(rec)?;
        self.store
            .put(&term_lease_path(rec.term), payload.clone())
            .await?;
        if self
            .store
            .get(&term_claim_path(rec.term + 1))
            .await?
            .is_some()
        {
            return Ok(false);
        }
        let _ = self.store.put(LEASE_PATH, payload).await;
        Ok(true)
    }
    pub async fn renew_lease(&self, rec: &mut LeaseRecord, writer_epoch: Epoch) -> DbResult<bool> {
        if self
            .store
            .get(&term_claim_path(rec.term + 1))
            .await?
            .is_some()
        {
            return Ok(false);
        }
        rec.lease_seq += 1;
        rec.writer_epoch = writer_epoch;
        self.publish_lease(rec).await
    }
}
