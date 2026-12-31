//! A disaster recovery job has no network client for the source replicas.
//! Pin the exact HEAD, verify replay *before* sealing, then materialize a new
//! set of immutable images. All retry identities include the deployment digest.
use super::*;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use simpledb_common::{
    config::{ObjectStoreConfig, StorageConfig},
    native::{Identity, Mode, Position},
};
use simpledb_consensus::StateMachine;
use simpledb_storage::{
    ObjectStoreClient,
    backup::{Head, Lifecycle, Owner, Piece, Repository, Seed, Successor},
    engine::native::{DataMachine, transaction::audit_archive},
};
use std::collections::BTreeMap;
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Isolation {
    pub source: Identity,
    pub manifest: String,
    pub job_id: Uuid,
    pub authority: String,
    pub ingress_disabled: bool,
    pub writers_disabled: bool,
    pub publishers_disabled: bool,
    pub deletes_disabled: bool,
}
#[derive(Serialize)]
pub struct RecoveryPlan {
    pub source: VerifiedBase,
    pub manifest: String,
    pub mode: Mode,
    pub cell: String,
    pub streams: Vec<String>,
    pub retirement: Option<Uuid>,
    pub successor_job: Option<Uuid>,
    pub transactions: u64,
    pub unresolved_prepares: u64,
    pub protected_delta: bool,
    pub possible_unarchived_tail: bool,
}
#[derive(Serialize)]
pub struct RestoreReport {
    pub plan: RecoveryPlan,
    pub job_id: Uuid,
    pub target: Identity,
    pub tables: BTreeMap<u64, BTreeMap<String, (u64, String)>>,
    pub copied_sst_bytes: u64,
    pub genesis: BTreeMap<u64, Piece>,
}
fn storage(root: &str) -> DbResult<ObjectStoreClient> {
    let cfg = ObjectStoreConfig::from_uri(root).map_err(crate::sem_err)?;
    ObjectStoreClient::new(&cfg)
}
fn planned(head: &Head) -> Option<Uuid> {
    match &head.lifecycle {
        Lifecycle::Active => None,
        Lifecycle::Retired { job } => Some(*job),
        Lifecycle::Sealed { retirement, .. } => *retirement,
    }
}
async fn source(root: &str) -> DbResult<(Repository, Rebuild, RecoveryPlan)> {
    source_with_store(root, storage(root)?).await
}
async fn source_with_store(
    root: &str,
    store: ObjectStoreClient,
) -> DbResult<(Repository, Rebuild, RecoveryPlan)> {
    let repo = Repository::discover(root, store.clone()).await?;
    let spec = repo.spec();
    let rebuilt = replay_archive_with_store(spec.clone(), store).await?;
    let (transactions, unresolved_prepares) =
        audit_archive(&rebuilt.groups, rebuilt.manifest.strict.as_ref())?;
    let head = &rebuilt.head;
    let retirement = planned(head);
    let successor_job = match &head.lifecycle {
        Lifecycle::Sealed { successor, .. } => Some(successor.job),
        _ => None,
    };
    let plan = RecoveryPlan {
        source: rebuilt.report(),
        manifest: hex::encode(rebuilt.proof()?.manifest),
        mode: spec.dr.mode,
        retirement,
        successor_job,
        transactions,
        unresolved_prepares,
        cell: spec.default_cell.clone(),
        streams: spec.streams.keys().cloned().collect(),
        protected_delta: rebuilt.manifest.strict.is_some(),
        possible_unarchived_tail: spec.dr.mode == Mode::Balanced && retirement.is_none(),
    };
    Ok((repo, rebuilt, plan))
}
pub async fn inspect_archive(root: &str) -> DbResult<RecoveryPlan> {
    Ok(source(root).await?.2)
}
pub async fn inspect_archive_with_store(
    root: &str,
    store: ObjectStoreClient,
) -> DbResult<RecoveryPlan> {
    Ok(source_with_store(root, store).await?.2)
}

pub async fn restore_native(
    root: &str,
    target: Arc<ClusterSpec>,
    job_id: Uuid,
    proof: Isolation,
) -> DbResult<RestoreReport> {
    target.validate()?;
    if job_id.is_nil()
        || proof.job_id != job_id
        || proof.authority.trim().is_empty()
        || !(proof.ingress_disabled
            && proof.writers_disabled
            && proof.publishers_disabled
            && proof.deletes_disabled)
    {
        return Err(crate::sem_err(
            "explicit source isolation evidence required",
        ));
    }
    let (source, rebuilt, mut plan) = source(root).await?;
    let spec = source.spec();
    let old = &rebuilt.head;
    if proof.source != spec.identity
        || proof.manifest != plan.manifest
        || plan.successor_job.is_some_and(|j| j != job_id)
        || spec.identity.successor()? != target.identity
        || spec.dr.mode != target.dr.mode
        || spec.streams.keys().ne(target.streams.keys())
        || spec.default_cell != target.default_cell
        || target.bootstrap_id == spec.bootstrap_id
        || spec
            .nodes
            .iter()
            .any(|n| target.nodes.iter().any(|d| n.store_id == d.store_id))
        || format!("{root}/").starts_with(&format!("{}/", target.dr.root))
        || format!("{}/", target.dr.root).starts_with(&format!("{root}/"))
    {
        return Err(crate::sem_err(
            "wrong recovery generation, isolation, placement, mode, job or source manifest",
        ));
    }
    let owner = Owner::new(&target, job_id);
    let successor = Successor {
        job: job_id,
        target: owner.clone(),
        source: old.tip.clone().ok_or(DbError::WriterFenced)?,
        isolation: Sha256::digest(serde_json::to_vec(&proof).map_err(crate::int_err)?).into(),
    };
    if let Lifecycle::Sealed { successor: s, .. } = &old.lifecycle
        && *s != successor
    {
        return Err(DbError::WriterFenced);
    }
    let dest = Repository::new(target.clone(), storage(&target.dr.root)?);
    dest.claim(&owner).await?;
    dest.preflight().await?;
    let sealed = source.seal(old, successor).await?;
    plan.successor_job = Some(job_id);
    let mut pieces = BTreeMap::new();
    let mut tables = BTreeMap::new();
    let mut files = Vec::new();
    let mut copied_sst_bytes = 0u64;
    for group in target.groups().skip(1).collect::<Vec<_>>() {
        let id = group.id;
        let src = &rebuilt.groups[&id];
        let dst = DataMachine::new(
            &target,
            group.clone(),
            StorageConfig::default(),
            dest.storage(),
            None,
        )
        .await?;
        let before = src.audit_view().await?;
        let bytes = src.successor_image(&dst, &sealed).await?;
        if before != dst.audit_view().await? || dst.cursor().lsn != src.cursor().lsn {
            return Err(crate::cor_err("table digest changed during recovery"));
        }
        tables.insert(id, before);
        let manifest = dst.manifest();
        let objects = dst
            .objects()
            .into_iter()
            .map(|v| (v.path.clone(), v))
            .collect::<BTreeMap<_, _>>();
        for sst in manifest
            .l0_ssts
            .iter()
            .chain(manifest.levels.iter().flatten())
        {
            let object = objects.get(&sst.path).ok_or(DbError::WriterFenced)?;
            let pin = ulid::Ulid::from_string(&sst.id).map_err(crate::cor_err)?;
            files.push((object.clone(), Uuid::from_bytes(pin.to_bytes())));
            copied_sst_bytes = copied_sst_bytes
                .checked_add(object.bytes)
                .ok_or(DbError::WriterFenced)?;
        }
        let content = dest.put(bytes.into()).await?;
        pieces.insert(
            id,
            Piece {
                position: Position {
                    group: group.uuid,
                    index: 1,
                    term: 1,
                },
                content,
                first: 0,
                lsn: dst.cursor().lsn,
            },
        );
    }
    let meta = rebuilt.meta.successor_image(&target, &sealed, files)?;
    let position = Position {
        group: target.groups().next().unwrap().uuid,
        index: 1,
        term: 1,
    };
    MetaMachine::new(target.clone())
        .stage(position, &meta)
        .await?;
    pieces.insert(
        META,
        Piece {
            position,
            content: dest.put(meta.into()).await?,
            first: 0,
            lsn: 0,
        },
    );
    dest.install_seed(&Seed {
        owner,
        sealed,
        pieces: pieces.clone(),
    })
    .await?;
    Ok(RestoreReport {
        plan,
        job_id,
        target: target.identity,
        tables,
        copied_sst_bytes,
        genesis: pieces,
    })
}

pub(super) async fn seed_replica(
    repo: &Repository,
    pool: &Pool,
    rep: &Replica,
    sm: &dyn StateMachine,
) -> DbResult<()> {
    if rep.identity.generation == 1 || rep.learner {
        return Ok(());
    }
    if let Some((head, _)) = repo.read_head().await?
        && (head.tip.is_some() || head.lifecycle != Lifecycle::Active)
    {
        return Err(crate::cor_err(
            "missing voter volume after activation, use learner replacement",
        ));
    }
    let seed = repo.seed().await?;
    let piece = seed
        .pieces
        .get(&rep.group.id)
        .ok_or(DbError::WriterFenced)?;
    let bytes = repo.get(&piece.content).await?;
    sm.stage(piece.position, &bytes).await?;
    pool.journal_for(rep.group.id).seed(rep, bytes.to_vec())
}

impl Cluster {
    /// Retirement and the normal publisher serialize at the same M leader.
    /// A leader crash leaves the closing round in Raft for the next publisher.
    pub(super) async fn begin_retirement(&self, job: Uuid) -> DbResult<MetaReply> {
        let _lock = self.backup.serial.lock().await;
        let r = self.recovery().await?;
        if let Some(old) = r.retirement {
            if old != job {
                return Err(DbError::WriterFenced);
            }
            return Ok(MetaReply::Recovery(Box::new(r)));
        }
        let t = self.timestamp(Demand::default()).await?;
        let (h, m) = self.backup.repo.latest().await?;
        if r.closing.is_some()
            || h.lifecycle != Lifecycle::Active
            || Some(h.publisher) != r.grant
            || h.publisher.grant.term != t.barrier.term
            || r.active.as_ref()
                != Some(&m.proof(h.tip.as_ref().ok_or(DbError::WriterFenced)?.digest))
        {
            return Err(crate::busy_err("waiting for current publication"));
        }
        self.write_meta(MetaCommand::Close {
            term: t.barrier.term,
            ts: t.first,
            round: t.round,
            retirement: Some(job),
        })
        .await
    }
}

pub async fn retire_native(
    spec: Arc<ClusterSpec>,
    net: &Network,
    job: Uuid,
    timeout: Duration,
) -> DbResult<RecoveryPlan> {
    if job.is_nil() || timeout.is_zero() {
        return Err(crate::sem_err("invalid retirement job or timeout"));
    }
    let repo = Repository::new(spec.clone(), storage(&spec.dr.root)?);
    let work = async {
        let mut requested = false;
        loop {
            if let Some((head, _)) = repo.read_head().await? {
                if let Some(id) = planned(&head) {
                    if id != job {
                        return Err(DbError::WriterFenced);
                    }
                    // Issue the final receipt only after independent offline replay.
                    let plan = inspect_archive(&spec.dr.root).await?;
                    if plan.retirement != Some(job)
                        || plan.protected_delta
                        || plan.unresolved_prepares != 0
                    {
                        return Err(DbError::WriterFenced);
                    }
                    return Ok(plan);
                }
                if head.lifecycle != Lifecycle::Active {
                    return Err(DbError::WriterFenced);
                }
            }
            if !requested {
                for n in net.nodes() {
                    match rpc::remote(net, n, &rpc::Call::Retire(job)).await {
                        Ok(Ok(rpc::Reply::Meta(MetaReply::Recovery(r))))
                            if r.retirement == Some(job) =>
                        {
                            requested = true;
                            break;
                        }
                        Ok(Err(DbError::WriterFenced)) => return Err(DbError::WriterFenced),
                        _ => {}
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(150)).await;
        }
    };
    tokio::time::timeout(timeout, work)
        .await
        .map_err(|_| crate::busy_err("retirement incomplete, retry the same job"))?
}
