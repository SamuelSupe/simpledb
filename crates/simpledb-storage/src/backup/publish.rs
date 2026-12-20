use super::*;
use futures::{StreamExt, TryStreamExt, stream};
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Publication {
    pub head: Head,
    pub manifest: Manifest,
    pub proof: Published,
}
type CachedHead = Arc<parking_lot::Mutex<Option<(Head, Option<String>)>>>;

#[derive(Clone)]
pub struct Publisher {
    repo: Repository,
    owner: Owner,
    grant: Authority,
    update_lock: Arc<tokio::sync::Mutex<()>>,
    last_head: CachedHead,
    last_manifest: Arc<parking_lot::Mutex<Option<(Blob, Manifest)>>>,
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
            update_lock: Default::default(),
            last_head: Default::default(),
            last_manifest: Default::default(),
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
    /// Return the latest published `(Head, Manifest)` from local cache when available,
    /// falling back to S3 on first use or after any conflict/fencing.
    pub async fn latest_cached(&self) -> R<(Head, Manifest)> {
        {
            let h = self.last_head.lock();
            let m = self.last_manifest.lock();
            if let (Some((head, _)), Some((blob, manifest))) = (h.as_ref(), m.as_ref())
                && head.tip.as_ref() == Some(blob)
                && head.sequence == manifest.sequence
                && head.publisher == self.grant
            {
                return Ok((head.clone(), manifest.clone()));
            }
        }
        let (head, manifest) = self.repo.latest().await?;
        if let Some(tip) = &head.tip {
            {
                let mut h = self.last_head.lock();
                if h.as_ref().is_none_or(|(cur, _)| head.revision > cur.revision) {
                    *h = Some((head.clone(), None));
                }
            }
            *self.last_manifest.lock() = Some((tip.clone(), manifest.clone()));
        }
        Ok((head, manifest))
    }
    /// Re-read after every CAS, even on timeout. Never attempt to reverse an
    /// ambiguous write. A newer publisher invalidates this handle permanently.
    async fn update(&self, acquire: bool, edit: impl Fn(&mut Head) -> R<()>) -> R<Head> {
        let _serialize = self.update_lock.lock().await;
        let mut error = None;
        for attempt_idx in 0..8 {
            // Fast path on non-acquire Steady-State Strict publishes: reuse cached `(Head, ETag)`
            // directly with S3 conditional `If-Match`, saving 1 full S3 `GET HEAD` RTT per batch.
            // Any CAS mismatch or error clears the cache and falls back to `read_head()`.
            let cached = if !acquire && attempt_idx == 0 {
                self.last_head
                    .lock()
                    .clone()
                    .and_then(|(h, etag)| etag.map(|t| (h, t)))
            } else {
                None
            };
            let used_cached = cached.is_some();
            let current = match cached {
                Some(pair) => Some(pair),
                None => self.repo.read_head().await?,
            };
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
            if let Some((old, old_tag)) = &current && *old == next {
                if used_cached {
                    // Never satisfy a no-op update purely from stale local cache:
                    // a newer publisher may have fenced HEAD on S3 since our last write.
                    *self.last_head.lock() = None;
                    continue;
                }
                *self.last_head.lock() = Some((next.clone(), Some(old_tag.clone())));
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
            let attempt = self.repo.store.replace_version_etag(HEAD, tag, bytes).await;
            #[cfg(test)]
            let attempt = if attempt.as_ref().is_ok_and(|o| o.is_some())
                && self.lost.swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                Err(sto("injected response loss"))
            } else {
                attempt
            };
            match attempt {
                Ok(Some(new_etag)) => {
                    *self.last_head.lock() = Some((next.clone(), new_etag));
                    return Ok(next);
                }
                Ok(None) => {
                    *self.last_head.lock() = None;
                }
                Err(e) => {
                    *self.last_head.lock() = None;
                    error = Some(e);
                }
            }
            if let Some((got, got_tag)) = self.repo.read_head().await? {
                if got == next {
                    *self.last_head.lock() = Some((got.clone(), Some(got_tag)));
                    return Ok(got);
                }
                if got.owner != self.owner || got.publisher.grant.term > self.grant.grant.term {
                    *self.last_head.lock() = None;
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
        self.repo.validate_manifest(&manifest, &self.owner)?;
        if let Some(previous) = &manifest.parent {
            let cached = {
                let guard = self.last_manifest.lock();
                guard
                    .as_ref()
                    .filter(|(b, _)| b == previous)
                    .map(|(_, m)| m.clone())
            };
            let prev = match cached {
                Some(m) => m,
                None => self.repo.get_manifest(previous, &self.owner).await?,
            };
            if !manifest.follows(&prev) {
                return Err(cor("discontinuous or regressive cut"));
            }
        }
        let blob = self.repo.put(encode(&manifest)?).await?;
        // Only an immutable, independently readable set may be advertised.
        // Pieces uploaded by this process are already verified; verify remote pieces with HEAD.
        let objects = manifest
            .pieces
            .values()
            .map(|p| p.content.clone())
            .collect::<Vec<_>>();
        let repo = self.repo.clone();
        stream::iter(objects)
            .map(move |b| {
                let repo = repo.clone();
                async move { repo.ensure_present(&b).await }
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
        let proof = manifest.proof(blob.digest);
        *self.last_manifest.lock() = Some((blob, manifest.clone()));
        // Optional audit trail at successful root CAS (including readback
        // after a lost reply), before M can activate this proof for clients.
        if tracing::enabled!(target: "simpledb::protection", tracing::Level::DEBUG) {
            let us = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_micros();
            if let Ok(row) = serde_json::to_string(&(us, &proof)) {
                tracing::debug!(target: "simpledb::protection", "native-root {row}");
            }
        }
        Ok(Publication {
            head,
            proof,
            manifest,
        })
    }
    #[cfg(test)]
    pub(super) fn lose_next_reply(&self) {
        self.lost.store(true, std::sync::atomic::Ordering::SeqCst);
    }
}
