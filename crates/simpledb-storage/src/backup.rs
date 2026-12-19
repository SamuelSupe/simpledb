//! Native recovery objects. HEAD is the sole authority. Listing is used only to reject
//! accidental ownership of a nonempty prefix during the first bootstrap.
use crate::{ObjectStoreClient, prelude::*};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::native::{ClusterSpec, Identity, Mode, Position, Published};
use std::collections::BTreeMap;
use uuid::Uuid;
pub mod archive;
mod publish;
mod restore;
pub use restore::{Seed, Successor};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Cut {
    pub identity: Identity,
    pub at: Position,
    pub round: u64,
    pub timestamp: u64,
    pub layout: u64,
    pub schema: u64,
    pub groups: BTreeMap<u64, Uuid>,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Seal {
    pub bytes: u64,
    pub at: Position,
    pub lsn: u64,
    pub round: u64,
    pub authority: Position,
}
impl Seal {
    pub fn covers(&self, c: &Cut, group: u64) -> bool {
        self.round == c.round
            && self.authority == c.at
            && self.at.index > 0
            && self.at.term > 0
            && c.groups.get(&group) == Some(&self.at.group)
    }
}
pub use publish::{Publication, Publisher};
#[cfg(test)]
mod tests;
pub const HEAD: &str = "HEAD";
const CLAIM: &str = "OWNER";
const VERSION: u16 = 1;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Owner {
    pub identity: Identity,
    pub lineage: Uuid,
    pub bootstrap: [u8; 32],
    pub mode: Mode,
}
impl Owner {
    pub fn new(spec: &ClusterSpec, lineage: Uuid) -> Self {
        Self {
            identity: spec.identity,
            lineage,
            bootstrap: spec.digest(),
            mode: spec.dr.mode,
        }
    }
}
#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Authority {
    pub node: u64,
    pub grant: Position,
}
#[derive(Clone, Copy, Default, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Limits {
    pub timestamp: u64,
    pub id: u64,
}
impl Limits {
    pub fn merge(self, other: Self) -> Self {
        Self {
            timestamp: self.timestamp.max(other.timestamp),
            id: self.id.max(other.id),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Blob {
    pub digest: [u8; 32],
    pub bytes: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Piece {
    pub position: Position,
    pub first: u64,
    pub content: Blob,
    pub lsn: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Manifest {
    pub owner: Owner,
    pub sequence: u64,
    pub parent: Option<Blob>,
    pub round: u64,
    pub safe_ts: u64,
    pub base: bool,
    /// Exact set of prewrites without a decision in this fast prefix.
    pub strict: Option<crate::engine::native::strict::Open>,
    pub pieces: BTreeMap<u64, Piece>,
}
impl Manifest {
    pub fn log_round(&self) -> R<u64> {
        self.round
            .checked_add(u64::from(self.strict.is_some()))
            .ok_or(E::WriterFenced)
    }
    /// Reusing a part never permits replacing its bytes at an unchanged position.
    pub fn follows(&self, prev: &Self) -> bool {
        if prev.sequence.checked_add(1) != Some(self.sequence)
            || self.owner != prev.owner
            || self.pieces.len() != prev.pieces.len()
            || self.parent.is_none()
        {
            return false;
        }
        if self.strict.is_some() {
            if self.base
                || self.round != prev.round
                || self.safe_ts != prev.safe_ts
                || self
                    .pieces
                    .get(&simpledb_common::native::META)
                    .map(|v| v.position)
                    != prev
                        .pieces
                        .get(&simpledb_common::native::META)
                        .map(|v| v.position)
                || self
                    .pieces
                    .iter()
                    .all(|(g, p)| prev.pieces.get(g).is_some_and(|v| v.position == p.position))
            {
                return false;
            }
        } else if self.base {
            if prev.strict.is_some() || self.round != prev.round || self.safe_ts != prev.safe_ts {
                return false;
            }
        } else if prev.round.checked_add(1) != Some(self.round) || self.safe_ts <= prev.safe_ts {
            return false;
        }
        prev.pieces.iter().all(|(id, p)| {
            self.pieces.get(id).is_some_and(|n| {
                if n.position.group != p.position.group
                    || n.position.term < p.position.term
                    || n.lsn < p.lsn
                {
                    return false;
                }
                if self.base {
                    return n.first == 0 && n.position == p.position && n.lsn == p.lsn;
                }
                if p.position.index.checked_add(1) != Some(n.first) {
                    return false;
                }
                n.position.index > p.position.index
                    || (self.strict.is_some()
                        && n.position == p.position
                        && n.lsn == p.lsn
                        && n.content == p.content)
            })
        })
    }
    pub fn proof(&self, digest: [u8; 32]) -> Published {
        Published {
            identity: self.owner.identity,
            sequence: self.sequence,
            manifest: digest,
            round: self.round,
            strict_delta: self.strict.is_some(),
            through: self
                .pieces
                .values()
                .map(|p| (p.position.group, p.position.index))
                .collect(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub enum Lifecycle {
    Active,
    Retired {
        job: Uuid,
    },
    Sealed {
        successor: Successor,
        retirement: Option<Uuid>,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Head {
    version: u16,
    pub owner: Owner,
    pub publisher: Authority,
    pub revision: u64,
    pub prior: [u8; 32],
    pub limits: Limits,
    pub tip: Option<Blob>,
    pub sequence: u64,
    pub lifecycle: Lifecycle,
}
#[derive(Clone)]
pub struct Repository {
    store: ObjectStoreClient,
    spec: Arc<ClusterSpec>,
    staging: Arc<archive::Staging>,
    verified: Arc<parking_lot::Mutex<std::collections::HashSet<[u8; 32]>>>,
}
pub(super) fn digest(b: &[u8]) -> [u8; 32] {
    Sha256::digest(b).into()
}
pub(super) fn encode<T: Serialize>(v: &T) -> R<B> {
    bincode::serialize(v).map(B::from).map_err(int_err)
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> R<T> {
    use bincode::Options;
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_limit(b.len() as u64)
        .deserialize(b)
        .map_err(cor)
}

impl Repository {
    pub fn new(spec: Arc<ClusterSpec>, store: ObjectStoreClient) -> Self {
        Self {
            spec,
            store,
            staging: Default::default(),
            verified: Default::default(),
        }
    }
    fn note_verified(&self, digest: [u8; 32]) {
        let mut set = self.verified.lock();
        if set.len() >= 8192 {
            set.clear();
        }
        set.insert(digest);
    }
    pub(super) fn is_verified(&self, blob: &Blob) -> bool {
        self.verified.lock().contains(&blob.digest)
    }
    pub(super) async fn ensure_present(&self, blob: &Blob) -> R<()> {
        if self.is_verified(blob) {
            return Ok(());
        }
        let path = self.path(blob);
        if self.store.exists(&path).await? {
            self.note_verified(blob.digest);
            return Ok(());
        }
        Err(cor(format!("missing backup object {path}")))
    }
    fn path(&self, blob: &Blob) -> String {
        let id = self.spec.identity;
        format!(
            "backup/{}/{}/{}",
            id.cluster_uuid,
            id.generation,
            hex::encode(blob.digest)
        )
    }
    pub async fn put(&self, bytes: B) -> R<Blob> {
        let blob = Blob {
            digest: digest(&bytes),
            bytes: bytes.len() as u64,
        };
        let path = self.path(&blob);
        match self.store.put_if_not_exists(&path, bytes).await {
            Ok(()) => {
                self.note_verified(blob.digest);
                Ok(blob)
            }
            Err(crate::store::ConditionalPutError::AlreadyExists) => {
                if self.is_verified(&blob) {
                    return Ok(blob);
                }
                self.get(&blob).await?;
                Ok(blob)
            }
            Err(crate::store::ConditionalPutError::Other(err)) => match self.get(&blob).await {
                Ok(_) => Ok(blob),
                Err(_) => Err(err),
            },
        }
    }
    pub async fn get(&self, blob: &Blob) -> R<B> {
        let path = self.path(blob);
        let data = self
            .store
            .get(&path)
            .await?
            .ok_or_else(|| cor(format!("missing backup object {path}")))?;
        if data.len() as u64 != blob.bytes || digest(&data) != blob.digest {
            return Err(cor(format!("wrong backup contents {path}")));
        }
        self.note_verified(blob.digest);
        Ok(data)
    }
    pub async fn preflight(&self) -> R<()> {
        let p = format!("probes/{}", Uuid::new_v4());
        let result = self.probe(&p).await;
        let _ = self.store.delete(&p).await;
        result
    }
    async fn probe(&self, path: &str) -> R<()> {
        let failed = || {
            E::Unsupported(
                "S3 conditional create, replace and stale-token rejection required".into(),
            )
        };
        if !self.store.replace_version(path, None, "a".into()).await?
            || self.store.replace_version(path, None, "b".into()).await?
        {
            return Err(failed());
        }
        let (a, first) = self.store.read_version(path).await?.ok_or_else(failed)?;
        if a != "a"
            || !self
                .store
                .replace_version(path, Some(&first), "c".into())
                .await?
            || self
                .store
                .replace_version(path, Some(&first), "d".into())
                .await?
        {
            return Err(failed());
        }
        let (c, next) = self.store.read_version(path).await?.ok_or_else(failed)?;
        if c != "c" || next == first {
            return Err(failed());
        }
        Ok(())
    }
    pub async fn claim(&self, owner: &Owner) -> R<()> {
        if owner.lineage.is_nil() || *owner != Owner::new(&self.spec, owner.lineage) {
            return Err(E::WriterFenced);
        }
        let bytes = encode(owner)?;
        if self.store.get(CLAIM).await?.is_none() {
            let present = self.store.list_prefix("").await?;
            if !present.is_empty() && !present.iter().any(|p| p == CLAIM) {
                return Err(cor("recovery prefix already in use"));
            }
            self.store
                .replace_version(CLAIM, None, bytes.clone())
                .await?;
        }
        if self.store.get(CLAIM).await?.as_ref() != Some(&bytes) {
            return Err(E::WriterFenced);
        }
        self.save_spec().await
    }
    pub async fn read_head(&self) -> R<Option<(Head, String)>> {
        let Some((bytes, tag)) = self.store.read_version(HEAD).await? else {
            return Ok(None);
        };
        let (raw, checksum): (B, [u8; 32]) = decode(&bytes)?;
        if digest(&raw) != checksum {
            return Err(cor("HEAD checksum mismatch"));
        }
        let head: Head = decode(&raw)?;
        if head.version != VERSION
            || head.owner != Owner::new(&self.spec, head.owner.lineage)
            || head.revision == 0
            || head.tip.is_some() != (head.sequence > 0)
        {
            return Err(cor("invalid HEAD or cluster identity"));
        }
        Ok(Some((head, tag)))
    }
    pub(super) fn validate_manifest(&self, manifest: &Manifest, owner: &Owner) -> R<()> {
        if manifest.owner != *owner
            || (manifest.strict.is_some() && manifest.base)
            || manifest.sequence == 0
            || manifest.pieces.len() != self.spec.groups().count()
            || (manifest.sequence == 1) != (manifest.parent.is_none())
            || (manifest.sequence == 1 && !manifest.base)
            || !self.spec.groups().all(|g| {
                manifest.pieces.get(&g.id).is_some_and(|p| {
                    p.position.group == g.uuid
                        && p.position.index > 0
                        && p.position.term > 0
                        && p.first <= p.position.index.saturating_add(1)
                        && (p.first == 0) == manifest.base
                })
            })
        {
            return Err(cor("manifest does not cover the configured groups"));
        }
        Ok(())
    }
    pub async fn get_manifest(&self, blob: &Blob, owner: &Owner) -> R<Manifest> {
        let manifest: Manifest = decode(&self.get(blob).await?)?;
        self.validate_manifest(&manifest, owner)?;
        Ok(manifest)
    }
    pub async fn latest(&self) -> R<(Head, Manifest)> {
        let (head, _) = self.read_head().await?.ok_or_else(|| cor("missing HEAD"))?;
        let m = self
            .get_manifest(
                head.tip.as_ref().ok_or_else(|| cor("missing baseline"))?,
                &head.owner,
            )
            .await?;
        if m.sequence != head.sequence {
            return Err(cor("mismatched sequence"));
        }
        Ok((head, m))
    }
}
