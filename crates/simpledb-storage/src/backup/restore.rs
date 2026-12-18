//! Only HEAD can retire a source or authorize a successor. Neither listings
//! nor orphaned candidate blobs are recovery evidence.
use super::*;

const SPEC: &str = "CLUSTER.json";
const SEED: &str = "RESTORE";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Successor {
    pub job: Uuid,
    pub target: Owner,
    pub source: Blob,
    pub isolation: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Seed {
    pub owner: Owner,
    pub sealed: Head,
    pub pieces: BTreeMap<u64, Piece>,
}

impl Repository {
    async fn immutable(&self, name: &str, bytes: B) -> R<()> {
        if self.store.get(name).await?.is_none() {
            let result = self.store.replace_version(name, None, bytes.clone()).await;
            if result.is_err() && self.store.get(name).await?.as_ref() != Some(&bytes) {
                result?;
            }
        }
        if self.store.get(name).await?.as_ref() != Some(&bytes) {
            return Err(E::WriterFenced);
        }
        Ok(())
    }

    pub(super) async fn save_spec(&self) -> R<()> {
        let bytes = serde_json::to_vec(&*self.spec).map_err(cor)?;
        self.immutable(SPEC, bytes.into()).await
    }

    pub async fn discover(root: &str, store: ObjectStoreClient) -> R<Self> {
        let bytes = store
            .get(SPEC)
            .await?
            .ok_or_else(|| cor("missing archived cluster spec"))?;
        let spec = Arc::new(ClusterSpec::parse(&bytes)?);
        if root != spec.dr.root {
            return Err(E::WriterFenced);
        }
        let repo = Self::new(spec, store);
        let (head, _) = repo.latest().await?;
        if repo.store.get(CLAIM).await? != Some(encode(&head.owner)?) {
            return Err(cor("archived owner mismatch"));
        }
        Ok(repo)
    }

    pub fn spec(&self) -> Arc<ClusterSpec> {
        self.spec.clone()
    }
    pub fn storage(&self) -> ObjectStoreClient {
        self.store.clone()
    }

    /// Compare the entire pinned head, including grants and reserved ranges.
    /// Re-read even an ambiguous conditional PUT. Never retry on a different tip.
    async fn freeze(&self, pin: &Head, lifecycle: Lifecycle) -> R<Head> {
        let (current, tag) = self.read_head().await?.ok_or(E::WriterFenced)?;
        if current.lifecycle == lifecycle && current == *pin {
            return Ok(current);
        }
        if current != *pin || current.tip.is_none() {
            return Err(E::WriterFenced);
        }
        let mut next = current.clone();
        next.prior = digest(&encode(&current)?);
        next.revision = current.revision.checked_add(1).ok_or(E::WriterFenced)?;
        next.lifecycle = lifecycle;
        let raw = encode(&next)?;
        let attempt = self
            .store
            .replace_version(HEAD, Some(&tag), encode(&(&raw, digest(&raw)))?)
            .await;
        if self.read_head().await?.is_some_and(|(got, _)| got == next) {
            return Ok(next);
        }
        attempt?;
        Err(E::WriterFenced)
    }

    pub async fn retire(&self, pin: &Head, job: Uuid, proof: &Published) -> R<Head> {
        if job.is_nil()
            || proof.strict_delta
            || proof.identity != pin.owner.identity
            || proof.sequence != pin.sequence
            || pin.tip.as_ref().map(|b| b.digest) != Some(proof.manifest)
            || !matches!(pin.lifecycle, Lifecycle::Active)
                && pin.lifecycle != (Lifecycle::Retired { job })
        {
            return Err(E::WriterFenced);
        }
        self.freeze(pin, Lifecycle::Retired { job }).await
    }

    pub async fn seal(&self, pin: &Head, successor: Successor) -> R<Head> {
        if successor.job.is_nil()
            || successor.target.lineage != successor.job
            || successor.isolation == [0; 32]
            || successor.target.bootstrap == [0; 32]
            || successor.target.identity != pin.owner.identity.successor()?
            || successor.target.mode != pin.owner.mode
            || pin.tip.as_ref() != Some(&successor.source)
        {
            return Err(E::WriterFenced);
        }
        let retirement = match &pin.lifecycle {
            Lifecycle::Active => None,
            Lifecycle::Retired { job } => Some(*job),
            Lifecycle::Sealed {
                successor: s,
                retirement,
            } if *s == successor => *retirement,
            _ => return Err(E::WriterFenced),
        };
        self.freeze(
            pin,
            Lifecycle::Sealed {
                successor,
                retirement,
            },
        )
        .await
    }

    fn check_seed(&self, seed: &Seed) -> R<()> {
        let Lifecycle::Sealed { successor, .. } = &seed.sealed.lifecycle else {
            return Err(E::WriterFenced);
        };
        if seed.owner != Owner::new(&self.spec, successor.job)
            || successor.target != seed.owner
            || seed.sealed.owner.identity.successor()? != self.spec.identity
            || seed.sealed.owner.mode != seed.owner.mode
            || seed.sealed.tip.as_ref() != Some(&successor.source)
            || seed.pieces.len() != self.spec.groups().count()
            || !self.spec.groups().all(|g| {
                seed.pieces.get(&g.id).is_some_and(|p| {
                    p.first == 0
                        && p.position
                            == (Position {
                                group: g.uuid,
                                term: 1,
                                index: 1,
                            })
                        && p.content.bytes > 0
                })
            })
        {
            return Err(E::WriterFenced);
        }
        Ok(())
    }
    /// Published last, after every group and SST has been copied and verified.
    pub async fn install_seed(&self, seed: &Seed) -> R<()> {
        self.check_seed(seed)?;
        let raw = encode(seed)?;
        self.immutable(SEED, encode(&(&raw, digest(&raw)))?).await
    }
    pub async fn seed(&self) -> R<Seed> {
        let bytes = self
            .store
            .get(SEED)
            .await?
            .ok_or_else(|| cor("no verified restore seed"))?;
        let (raw, checksum): (B, [u8; 32]) = decode(&bytes)?;
        if digest(&raw) != checksum {
            return Err(cor("damaged restore seed"));
        }
        let seed: Seed = decode(&raw)?;
        self.check_seed(&seed)?;
        if self.store.get(CLAIM).await? != Some(encode(&seed.owner)?) {
            return Err(E::WriterFenced);
        }
        Ok(seed)
    }
}
