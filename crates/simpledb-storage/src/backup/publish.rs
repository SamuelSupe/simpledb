use super::*;
use futures::{StreamExt, TryStreamExt, stream};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Publication {
    pub head: Head,
    pub manifest: Manifest,
    pub proof: Published,
}
#[derive(Clone)]
pub struct Publisher {
    repo: Repository,
    owner: Owner,
    grant: Authority,
    #[cfg(test)]
    lost: Arc<std::sync::atomic::AtomicBool>,
}

impl Publisher {
    pub async fn acquire(repo: Repository, owner: Owner, grant: Authority) -> R<Self> {
        Self::open(repo, owner, grant, true).await
    }
    pub async fn open(
        repo: Repository,
        owner: Owner,
        grant: Authority,
        allow_create: bool,
    ) -> R<Self> {
        let meta = repo.spec.groups().next().unwrap();
        if grant.grant.group != meta.uuid
            || grant.node == 0
            || grant.grant.term == 0
            || grant.grant.index == 0
        {
            return Err(E::WriterFenced);
        }
        repo.claim(&owner).await?;
        repo.preflight().await?;
        let this = Self {
            repo,
            owner,
            grant,
            #[cfg(test)]
            lost: Default::default(),
        };
        this.update(true, |head| {
            if !allow_create && head.tip.is_none() {
                Err(cor("active cluster has no S3 baseline"))
            } else {
                Ok(())
            }
        })
        .await?;
        Ok(this)
    }

    pub fn repo(&self) -> &Repository {
        &self.repo
    }
    pub fn authority(&self) -> Authority {
        self.grant
    }
    pub fn owner(&self) -> &Owner {
        &self.owner
    }
    /// Re-read after every CAS, even on timeout. Never attempt to reverse an
    /// ambiguous write. A newer publisher invalidates this handle permanently.
    async fn update(&self, acquire: bool, edit: impl Fn(&mut Head) -> R<()>) -> R<Head> {
        let mut error = None;
        for _ in 0..8 {
            let current = self.repo.read_head().await?;
            let (mut next, tag) = match current.as_ref() {
                Some((old, tag)) => {
                    if old.owner != self.owner
                        || old.lifecycle != Lifecycle::Active
                        || (old.publisher != self.grant
                            && (!acquire
                                || old.publisher.grant.term >= self.grant.grant.term
                                || old.publisher.grant.index >= self.grant.grant.index))
                    {
                        return Err(E::WriterFenced);
                    }
                    (old.clone(), Some(tag.as_str()))
                }
                None if acquire => (
                    Head {
                        version: VERSION,
                        owner: self.owner.clone(),
                        publisher: self.grant,
                        revision: 0,
                        prior: [0; 32],
                        limits: Limits::default(),
                        tip: None,
                        sequence: 0,
                        lifecycle: Lifecycle::Active,
                    },
                    None,
                ),
                None => return Err(cor("missing recovery root")),
            };
            next.publisher = self.grant;
            edit(&mut next)?;
            if current.as_ref().is_some_and(|(old, _)| *old == next) {
                return Ok(next);
            }
            if let Some((old, _)) = &current {
                next.prior = digest(&encode(old)?);
            }
            next.revision = next
                .revision
                .checked_add(1)
                .ok_or_else(|| cor("HEAD revision exhausted"))?;
            let raw = encode(&next)?;
            let bytes = encode(&(&raw, digest(&raw)))?;
            let attempt = self.repo.store.replace_version(HEAD, tag, bytes).await;
            #[cfg(test)]
            let attempt = if attempt.as_ref().is_ok_and(|b| *b)
                && self.lost.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                Err(sto("injected response loss"))
            } else {
                attempt
            };
            if let Err(e) = attempt {
                error = Some(e);
            }
            if let Some((got, _)) = self.repo.read_head().await? {
                if got == next {
                    return Ok(got);
                }
                if got.owner != self.owner || got.publisher.grant.term > self.grant.grant.term {
                    return Err(E::WriterFenced);
                }
            }
        }
        Err(error.unwrap_or_else(|| E::ServerBusy("concurrent recovery publishers".into())))
    }
    pub async fn reserve(&self, limits: Limits) -> R<Head> {
        self.update(false, |h| {
            h.limits = h.limits.merge(limits);
            Ok(())
        })
        .await
    }

    pub async fn publish(&self, manifest: Manifest, limits: Limits) -> R<Publication> {
        if manifest.owner != self.owner {
            return Err(E::WriterFenced);
        }
        let blob = self.repo.put(encode(&manifest)?).await?;
        self.repo.get_manifest(&blob, &self.owner).await?;
        if let Some(previous) = &manifest.parent {
            let prev = self.repo.get_manifest(previous, &self.owner).await?;
            if prev.sequence.checked_add(1) != Some(manifest.sequence)
                || prev.safe_ts > manifest.safe_ts
                || prev.round > manifest.round
                || prev.pieces.iter().any(|(id, a)| {
                    let b = &manifest.pieces[id];
                    a.position.index > b.position.index
                        || a.position.term > b.position.term
                        || a.lsn > b.lsn
                        || (a.position.index == b.position.index
                            && a.position.term != b.position.term)
                        || (!manifest.base && a.position.index.checked_add(1) != Some(b.first))
                })
            {
                return Err(cor("discontinuous or regressive cut"));
            }
        }
        // Only an immutable, independently readable set may be advertised.
        let objects = manifest
            .pieces
            .values()
            .map(|p| p.content.clone())
            .collect::<Vec<_>>();
        let repo = self.repo.clone();
        stream::iter(objects)
            .map(move |b| {
                let repo = repo.clone();
                async move { repo.get(&b).await.map(drop) }
            })
            .buffer_unordered(4)
            .try_collect::<Vec<_>>()
            .await?;
        let head = self
            .update(false, |h| {
                if h.tip.as_ref() == Some(&blob) {
                    return Ok(());
                }
                if h.tip != manifest.parent || h.sequence.checked_add(1) != Some(manifest.sequence)
                {
                    return Err(E::WriteConflict("another backup was published".into()));
                }
                h.limits = h.limits.merge(limits);
                if h.limits.timestamp <= manifest.safe_ts || h.limits.id == 0 {
                    return Err(cor("unreserved timestamp or ID range"));
                }
                h.tip = Some(blob.clone());
                h.sequence = manifest.sequence;
                Ok(())
            })
            .await?;
        Ok(Publication {
            head,
            proof: manifest.proof(blob.digest),
            manifest,
        })
    }
    #[cfg(test)]
    pub(super) fn lose_next_reply(&self) {
        self.lost.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}
