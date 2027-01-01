//! Deterministic Meta-Raft commands. No network access, local leases or wall clock on apply.
pub mod admission;
pub mod membership;
pub mod objects;
pub mod recovery;
use async_trait::async_trait;
use objects::{ObjectAction, ObjectState, Objects};
use parking_lot::RwLock;
use recovery::{Recovery, RecoveryOp};
use serde::{Deserialize, Serialize};
use simpledb_common::{
    DbError, DbResult,
    native::{ClusterSpec, Group, Identity, META, Mode, Node, Position},
};
use simpledb_consensus::StateMachine;
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Placement {
    pub group: Group,
    pub epoch: u64,
    /// Peer IDs are immutable. Replacing a node allocates a fresh one.
    pub peers: BTreeMap<u64, u64>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Directory {
    pub identity: Identity,
    pub bootstrap_id: Uuid,
    pub digest: [u8; 32],
    pub initialized: Position,
    pub mode: Mode,
    pub default_cell: String,
    pub nodes: BTreeMap<u64, Node>,
    pub fleet: membership::Fleet,
    pub placements: BTreeMap<u64, Placement>,
    pub version: u64,
}
impl Directory {
    fn initial(spec: &ClusterSpec, at: Position) -> Self {
        Self {
            identity: spec.identity,
            bootstrap_id: spec.bootstrap_id,
            digest: spec.digest(),
            initialized: at,
            mode: spec.dr.mode,
            default_cell: spec.default_cell.clone(),
            fleet: membership::Fleet::new(spec),
            nodes: spec.nodes.iter().map(|n| (n.id, n.clone())).collect(),
            placements: spec
                .groups()
                .map(|group| {
                    let peers = group.voters.iter().copied().map(|p| (p, p)).collect();
                    (
                        group.id,
                        Placement {
                            peers,
                            group,
                            epoch: 1,
                        },
                    )
                })
                .collect(),
            version: 1,
        }
    }
    pub fn validate(&self, spec: &ClusterSpec) -> DbResult<()> {
        if self.identity != spec.identity
            || self.bootstrap_id != spec.bootstrap_id
            || self.digest != spec.digest()
            || self.mode != spec.dr.mode
            || self.initialized.group != spec.groups().next().unwrap().uuid
            || self.initialized.index == 0
            || self.initialized.term == 0
            || self.version == 0
            || self.placements.len() != spec.groups().count()
            || !spec.groups().all(|g| {
                self.placements.get(&g.id).is_some_and(|p| {
                    p.group == g
                        && p.epoch != 0
                        && membership::zones(
                            spec.placement,
                            spec.voters,
                            &self.nodes,
                            &p.peers,
                            g.id == META,
                        )
                        .is_ok()
                })
            })
        {
            return Err(bad("metadata incarnation or placement mismatch"));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MetaCommand {
    Bootstrap {
        id: Uuid,
        digest: [u8; 32],
        lineage: Uuid,
    },
    Schedule(Box<membership::Command>),
    SetAutomation(membership::Switch),
    Recovery(RecoveryOp),
    Close {
        term: u64,
        round: u64,
        ts: u64,
        retirement: Option<Uuid>,
    },
    Admission(admission::Command),
    Object(ObjectAction),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MetaQuery {
    Job(Uuid),
    Directory,
    Recovery,
    Object(String),
    Bucket(u16),
    Buckets,
    Admission(admission::Query),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum MetaReply {
    Job(Option<Box<membership::Job>>),
    Directory(Box<Directory>),
    Recovery(Box<Recovery>),
    Object(Option<Box<ObjectState>>),
    Owner(u64),
    Buckets(Vec<u64>),
    Pending,
    Admission(Box<admission::Reply>),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Image {
    history: BTreeMap<Uuid, membership::Job>,
    pub layout: Directory,
    pub recovery: Recovery,
    pub objects: Objects,
    pub admission: admission::Admission,
    pub buckets: Vec<u64>,
}
impl Image {
    fn query(&self, q: &MetaQuery) -> DbResult<MetaReply> {
        match q {
            MetaQuery::Job(id) => Ok(MetaReply::Job(
                self.layout
                    .fleet
                    .current
                    .as_ref()
                    .filter(|j| j.request.job == *id)
                    .or_else(|| self.history.get(id))
                    .cloned()
                    .map(Box::new),
            )),
            MetaQuery::Admission(q) => Ok(MetaReply::Admission(Box::new(self.admission.query(
                &self.layout,
                &self.recovery,
                q,
            )?))),
            MetaQuery::Buckets => Ok(MetaReply::Buckets(self.buckets.clone())),
            MetaQuery::Bucket(b) => Ok(MetaReply::Owner(
                *self
                    .buckets
                    .get(*b as usize)
                    .ok_or_else(|| bad("invalid replay bucket"))?,
            )),
            MetaQuery::Directory => Ok(MetaReply::Directory(Box::new(self.layout.clone()))),
            MetaQuery::Recovery => Ok(MetaReply::Recovery(Box::new(self.recovery.clone()))),
            MetaQuery::Object(path) => Ok(MetaReply::Object(
                self.objects.get(path).cloned().map(Box::new),
            )),
        }
    }
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetaLeaseSnapshot {
    pub security_epoch: u64,
    pub catalog_version: u64,
    pub round: u64,
    pub sealing: bool,
    pub retiring: bool,
}

/// Backward-compatible bincode decoding for persisted `Directory`, `Image`, and `MetaCommand`
/// records written before variable voter counts (`Group.voters: [u64; 3]`, `Repair.witnesses: [u64; 2]`).
mod legacy_v1 {
    use super::*;
    use std::collections::BTreeSet;

    #[derive(Deserialize)]
    struct LegacyGroup {
        id: u64,
        uuid: Uuid,
        name: String,
        voters: [u64; 3],
    }
    impl From<LegacyGroup> for Group {
        fn from(g: LegacyGroup) -> Self {
            Self {
                id: g.id,
                uuid: g.uuid,
                name: g.name,
                voters: g.voters.to_vec(),
            }
        }
    }

    #[derive(Deserialize)]
    struct LegacyPlacement {
        group: LegacyGroup,
        epoch: u64,
        peers: BTreeMap<u64, u64>,
    }
    impl From<LegacyPlacement> for Placement {
        fn from(p: LegacyPlacement) -> Self {
            Self {
                group: p.group.into(),
                epoch: p.epoch,
                peers: p.peers,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) struct LegacyRepair {
        group: u64,
        peer: u64,
        source: u64,
        witnesses: [u64; 2],
        term: u64,
        leader: u64,
        meta_term: u64,
        elapsed_ms: u64,
        observations: u64,
        cause: membership::Failure,
    }
    impl From<LegacyRepair> for membership::Repair {
        fn from(r: LegacyRepair) -> Self {
            Self {
                group: r.group,
                peer: r.peer,
                source: r.source,
                witnesses: r.witnesses.to_vec(),
                term: r.term,
                leader: r.leader,
                meta_term: r.meta_term,
                elapsed_ms: r.elapsed_ms,
                observations: r.observations,
                cause: r.cause,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) enum LegacyIntent {
        Join(Node),
        Drain(u64),
        Maintain(membership::Maintenance),
        Repair(LegacyRepair),
        Balance(membership::Balance),
    }
    impl From<LegacyIntent> for membership::Intent {
        fn from(i: LegacyIntent) -> Self {
            match i {
                LegacyIntent::Join(n) => Self::Join(n),
                LegacyIntent::Drain(id) => Self::Drain(id),
                LegacyIntent::Maintain(m) => Self::Maintain(m),
                LegacyIntent::Repair(r) => Self::Repair(r.into()),
                LegacyIntent::Balance(b) => Self::Balance(b),
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) struct LegacyRequest {
        job: Uuid,
        expected: u64,
        intent: LegacyIntent,
    }
    impl From<LegacyRequest> for membership::Request {
        fn from(r: LegacyRequest) -> Self {
            Self {
                job: r.job,
                expected: r.expected,
                intent: r.intent.into(),
            }
        }
    }

    #[derive(Deserialize)]
    struct LegacyJob {
        request: LegacyRequest,
        accepted: Position,
        phase: membership::Phase,
        changes: Vec<membership::Move>,
        completed: Vec<Position>,
        reserved: BTreeMap<u64, u64>,
        cancel: bool,
        unavailable: Option<u64>,
        stop: Option<membership::Stop>,
        window: Option<Box<membership::Window>>,
        election: Option<membership::Election>,
        finished: Option<Position>,
    }
    impl From<LegacyJob> for membership::Job {
        fn from(j: LegacyJob) -> Self {
            Self {
                request: j.request.into(),
                accepted: j.accepted,
                phase: j.phase,
                changes: j.changes,
                completed: j.completed,
                reserved: j.reserved,
                cancel: j.cancel,
                unavailable: j.unavailable,
                stop: j.stop,
                window: j.window,
                election: j.election,
                finished: j.finished,
            }
        }
    }

    #[derive(Deserialize)]
    struct LegacyFleet {
        revision: u64,
        repairs: u64,
        control: membership::Control,
        last_repair: Option<Uuid>,
        failed_stores: BTreeSet<Uuid>,
        next_peer: u64,
        current: Option<LegacyJob>,
        retired: BTreeMap<u64, membership::Stop>,
        invalid_peers: BTreeSet<(u64, u64)>,
    }
    impl From<LegacyFleet> for membership::Fleet {
        fn from(f: LegacyFleet) -> Self {
            Self {
                revision: f.revision,
                repairs: f.repairs,
                control: f.control,
                last_repair: f.last_repair,
                failed_stores: f.failed_stores,
                next_peer: f.next_peer,
                current: f.current.map(Into::into),
                retired: f.retired,
                invalid_peers: f.invalid_peers,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) struct LegacyDirectory {
        identity: Identity,
        bootstrap_id: Uuid,
        digest: [u8; 32],
        initialized: Position,
        mode: Mode,
        default_cell: String,
        nodes: BTreeMap<u64, Node>,
        fleet: LegacyFleet,
        placements: BTreeMap<u64, LegacyPlacement>,
        version: u64,
    }
    impl From<LegacyDirectory> for Directory {
        fn from(d: LegacyDirectory) -> Self {
            Self {
                identity: d.identity,
                bootstrap_id: d.bootstrap_id,
                digest: d.digest,
                initialized: d.initialized,
                mode: d.mode,
                default_cell: d.default_cell,
                nodes: d.nodes,
                fleet: d.fleet.into(),
                placements: d
                    .placements
                    .into_iter()
                    .map(|(k, v)| (k, v.into()))
                    .collect(),
                version: d.version,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) struct LegacyV1Image {
        history: BTreeMap<Uuid, LegacyJob>,
        layout: LegacyDirectory,
        recovery: Recovery,
        objects: Objects,
        admission: admission::Admission,
        buckets: Vec<u64>,
    }
    impl From<LegacyV1Image> for Image {
        fn from(l: LegacyV1Image) -> Self {
            Self {
                history: l.history.into_iter().map(|(k, v)| (k, v.into())).collect(),
                layout: l.layout.into(),
                recovery: l.recovery,
                objects: l.objects,
                admission: l.admission,
                buckets: l.buckets,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) struct LegacyV0Image {
        history: BTreeMap<Uuid, LegacyJob>,
        layout: LegacyDirectory,
        recovery: Recovery,
        objects: Objects,
        admission: admission::LegacyAdmission,
        buckets: Vec<u64>,
    }
    impl From<LegacyV0Image> for Image {
        fn from(l: LegacyV0Image) -> Self {
            Self {
                history: l.history.into_iter().map(|(k, v)| (k, v.into())).collect(),
                layout: l.layout.into(),
                recovery: l.recovery,
                objects: l.objects,
                admission: l.admission.into(),
                buckets: l.buckets,
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) enum LegacyScheduleCommand {
        Submit(LegacyRequest, membership::Resources),
        Advance {
            job: Uuid,
            revision: u64,
            evidence: membership::Evidence,
            observed_ms: u64,
        },
        Unavailable {
            job: Uuid,
            revision: u64,
            peer: u64,
            term: u64,
            observations: u64,
            elapsed_ms: u64,
            cause: membership::Failure,
        },
        Cancel {
            job: Uuid,
            revision: u64,
        },
    }
    impl From<LegacyScheduleCommand> for membership::Command {
        fn from(c: LegacyScheduleCommand) -> Self {
            match c {
                LegacyScheduleCommand::Submit(req, r) => Self::Submit(req.into(), r),
                LegacyScheduleCommand::Advance {
                    job,
                    revision,
                    evidence,
                    observed_ms,
                } => Self::Advance {
                    job,
                    revision,
                    evidence,
                    observed_ms,
                },
                LegacyScheduleCommand::Unavailable {
                    job,
                    revision,
                    peer,
                    term,
                    observations,
                    elapsed_ms,
                    cause,
                } => Self::Unavailable {
                    job,
                    revision,
                    peer,
                    term,
                    observations,
                    elapsed_ms,
                    cause,
                },
                LegacyScheduleCommand::Cancel { job, revision } => Self::Cancel { job, revision },
            }
        }
    }

    #[derive(Deserialize)]
    pub(super) enum LegacyMetaCommand {
        Bootstrap {
            id: Uuid,
            digest: [u8; 32],
            lineage: Uuid,
        },
        Schedule(Box<LegacyScheduleCommand>),
        SetAutomation(membership::Switch),
        Recovery(RecoveryOp),
        Close {
            term: u64,
            round: u64,
            ts: u64,
            retirement: Option<Uuid>,
        },
        Admission(admission::Command),
        Object(ObjectAction),
    }
    impl From<LegacyMetaCommand> for MetaCommand {
        fn from(c: LegacyMetaCommand) -> Self {
            match c {
                LegacyMetaCommand::Bootstrap {
                    id,
                    digest,
                    lineage,
                } => Self::Bootstrap {
                    id,
                    digest,
                    lineage,
                },
                LegacyMetaCommand::Schedule(cmd) => Self::Schedule(Box::new((*cmd).into())),
                LegacyMetaCommand::SetAutomation(op) => Self::SetAutomation(op),
                LegacyMetaCommand::Recovery(op) => Self::Recovery(op),
                LegacyMetaCommand::Close {
                    term,
                    round,
                    ts,
                    retirement,
                } => Self::Close {
                    term,
                    round,
                    ts,
                    retirement,
                },
                LegacyMetaCommand::Admission(cmd) => Self::Admission(cmd),
                LegacyMetaCommand::Object(op) => Self::Object(op),
            }
        }
    }
}

fn v2_request_valid(r: &membership::Request) -> bool {
    match &r.intent {
        membership::Intent::Repair(rep) => {
            rep.witnesses.len() >= 2 && rep.group != 0 && rep.peer != 0 && rep.source != 0
        }
        _ => true,
    }
}

fn v2_job_valid(j: &membership::Job) -> bool {
    v2_request_valid(&j.request)
}

fn v2_directory_valid(d: &Directory) -> bool {
    !d.placements.is_empty()
        && d.placements.values().all(|p| {
            simpledb_common::native::validate_voters(p.group.voters.len()).is_ok()
                && p.group.voters.len() == p.peers.len()
        })
        && d.fleet.current.as_ref().is_none_or(v2_job_valid)
}

fn v2_image_valid(img: &Image) -> bool {
    v2_directory_valid(&img.layout) && img.history.values().all(v2_job_valid)
}

fn v2_meta_command_valid(cmd: &MetaCommand) -> bool {
    match cmd {
        MetaCommand::Schedule(c) => match c.as_ref() {
            membership::Command::Submit(req, _) => v2_request_valid(req),
            _ => true,
        },
        _ => true,
    }
}

/// Decode a persisted bincode `Directory`, supporting both variable-voter and legacy 3-voter images.
pub fn decode_directory(bytes: &[u8], limit: u64) -> DbResult<Directory> {
    use bincode::Options as _;
    let strict = bincode::options()
        .with_fixint_encoding()
        .reject_trailing_bytes()
        .with_limit(limit);
    if let Ok(d) = strict.deserialize::<Directory>(bytes)
        && v2_directory_valid(&d)
    {
        return Ok(d);
    }
    if let Ok(d) = strict.deserialize::<legacy_v1::LegacyDirectory>(bytes) {
        return Ok(Directory::from(d));
    }
    let lenient = bincode::options()
        .with_fixint_encoding()
        .allow_trailing_bytes()
        .with_limit(limit);
    if let Ok(d) = lenient.deserialize::<Directory>(bytes)
        && v2_directory_valid(&d)
    {
        return Ok(d);
    }
    lenient
        .deserialize::<legacy_v1::LegacyDirectory>(bytes)
        .map(Directory::from)
        .map_err(bad)
}

#[derive(Deserialize)]
struct LegacyImage {
    history: BTreeMap<Uuid, membership::Job>,
    layout: Directory,
    recovery: Recovery,
    objects: Objects,
    admission: admission::LegacyAdmission,
    buckets: Vec<u64>,
}
impl From<LegacyImage> for Image {
    fn from(l: LegacyImage) -> Self {
        Self {
            history: l.history,
            layout: l.layout,
            recovery: l.recovery,
            objects: l.objects,
            admission: l.admission.into(),
            buckets: l.buckets,
        }
    }
}

pub struct MetaMachine {
    spec: Arc<ClusterSpec>,
    image: RwLock<Option<Image>>,
    last_applied_index: std::sync::atomic::AtomicU64,
    publications: tokio::sync::watch::Sender<u64>,
    sealed_for: tokio::sync::watch::Sender<u64>,
    security_updates: tokio::sync::watch::Sender<(u64, u64)>,
}

fn bad(s: impl std::fmt::Display) -> DbError {
    DbError::Corruption(format!("meta: {s}"))
}
impl MetaMachine {
    /// Called only after stopping the old local peer and its apply loop.
    pub fn unmount(&self) {
        *self.image.write() = None;
        self.last_applied_index
            .store(0, std::sync::atomic::Ordering::Release);
        self.publications.send_replace(0);
        self.sealed_for.send_replace(0);
        self.security_updates.send_replace((0, 0));
    }
    /// A scheduling hint only. Notifications never substitute for a
    /// quorum read or a check of the manifest and participant positions.
    pub fn publications(&self) -> tokio::sync::watch::Receiver<u64> {
        self.publications.subscribe()
    }
    /// The newest admission round whose predecessor is fully sealed.
    /// Only a scheduling hint. Every waiter still needs a new M ticket.
    pub fn seal_updates(&self) -> tokio::sync::watch::Receiver<u64> {
        self.sealed_for.subscribe()
    }
    /// Monotonic `(security_epoch, catalog_version)` updates applied locally.
    pub fn security_updates(&self) -> tokio::sync::watch::Receiver<(u64, u64)> {
        self.security_updates.subscribe()
    }
    /// Local unbarriered Meta lease metadata snapshot. Callers MUST pair this
    /// with a Raft leader quorum lease or `read_index` before granting remote leases.
    pub fn lease_snapshot(&self) -> DbResult<MetaLeaseSnapshot> {
        let guard = self.image.read();
        let state = guard.as_ref().ok_or(DbError::WriterFenced)?;
        let a = &state.admission;
        let r = &state.recovery;
        if r.active.is_none() {
            return Err(DbError::ServerBusy(
                "catalog, recovery or snapshot barrier pending".into(),
            ));
        }
        Ok(MetaLeaseSnapshot {
            security_epoch: a.security_epoch.max(admission::INITIAL_SECURITY_EPOCH),
            catalog_version: a.schema,
            round: a.round,
            sealing: r.closing.as_ref().is_some_and(|c| c.seals.is_empty()),
            retiring: r.retirement.is_some(),
        })
    }
    /// Local unbarriered `security_epoch` of the Meta state machine.
    pub fn security_epoch(&self) -> DbResult<u64> {
        Ok(self.lease_snapshot()?.security_epoch)
    }
    pub fn new(spec: Arc<ClusterSpec>) -> Self {
        Self {
            spec,
            image: RwLock::new(None),
            last_applied_index: std::sync::atomic::AtomicU64::new(0),
            publications: tokio::sync::watch::channel(0).0,
            sealed_for: tokio::sync::watch::channel(0).0,
            security_updates: tokio::sync::watch::channel((0, 0)).0,
        }
    }
    /// Finish only a catalog decision covered by the verified archive. This
    /// operates on an isolated reconstruction, never on a live Raft peer.
    pub fn expose_restored(
        &self,
        head: &simpledb_storage::backup::Head,
        m: &simpledb_storage::backup::Manifest,
    ) -> DbResult<()> {
        let proof = m.proof(head.tip.as_ref().ok_or(DbError::WriterFenced)?.digest);
        let mut guard = self.image.write();
        let s = guard.as_mut().ok_or(DbError::WriterFenced)?;
        if s.recovery.owner != head.owner
            || head.owner != m.owner
            || head.sequence != m.sequence
            || head.limits.merge(s.recovery.limits) != head.limits
        {
            return Err(DbError::WriterFenced);
        }
        s.recovery.active = Some(proof);
        s.recovery.limits = head.limits;
        s.recovery.safe_ts = m.safe_ts;
        s.recovery.revision = head.revision;
        if let Some(id) = s.admission.current {
            let at = m.pieces[&META].position;
            s.admission
                .apply(&s.layout, &s.recovery, at, admission::Command::Expose(id))?;
        }
        s.recovery.closing = None;
        Ok(())
    }
    /// Construct the new generation at log position one. The sealed deployment
    /// contributes business state, never peers, old reader leases or delete permits.
    pub fn successor_image(
        &self,
        spec: &ClusterSpec,
        sealed: &simpledb_storage::backup::Head,
        files: Vec<(simpledb_common::native::ObjectVersion, Uuid)>,
    ) -> DbResult<Vec<u8>> {
        let simpledb_storage::backup::Lifecycle::Sealed { successor, .. } = &sealed.lifecycle
        else {
            return Err(DbError::WriterFenced);
        };
        let guard = self.image.read();
        let old = guard.as_ref().ok_or(DbError::WriterFenced)?;
        if old.recovery.owner != sealed.owner
            || old.layout.identity.successor()? != spec.identity
            || old.recovery.active.as_ref().map(|p| p.manifest) != Some(successor.source.digest)
            || old.recovery.limits != sealed.limits
            || self.spec.streams.keys().ne(spec.streams.keys())
            || old.layout.default_cell != spec.default_cell
            || successor.target.bootstrap != spec.digest()
        {
            return Err(DbError::WriterFenced);
        }
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            index: 1,
            term: 1,
        };
        let layout = Directory::initial(spec, at);
        let mut objects = Objects::default();
        for (object, owner) in files {
            objects.apply(
                &layout,
                at,
                ObjectAction {
                    object,
                    operation: objects::Operation::Pin(owner),
                },
            )?;
        }
        let mut recovery = Recovery::new(spec, successor.job);
        recovery.limits = sealed.limits;
        let image = Image {
            history: Default::default(),
            layout,
            recovery,
            objects,
            admission: old.admission.successor(sealed.limits)?,
            buckets: old.buckets.clone(),
        };
        bincode::serialize(&(at, Some(image))).map_err(bad)
    }

    /// The service must complete a fresh ReadIndex before using this view for a decision.
    pub fn query(&self, q: &MetaQuery) -> DbResult<MetaReply> {
        match self.image.read().as_ref() {
            Some(i) => i.query(q),
            None => Ok(MetaReply::Pending),
        }
    }
    fn execute(&self, at: Position, cmd: MetaCommand) -> DbResult<MetaReply> {
        let mut guard = self.image.write();
        match cmd {
            MetaCommand::Bootstrap {
                id,
                digest,
                lineage,
            } => {
                if lineage.is_nil() || self.spec.bootstrap_id != id || self.spec.digest() != digest
                {
                    return Err(DbError::WriteConflict("conflicting bootstrap".into()));
                }
                let state = guard.get_or_insert_with(|| Image {
                    history: Default::default(),
                    layout: Directory::initial(&self.spec, at),
                    recovery: Recovery::new(&self.spec, lineage),
                    objects: Objects::default(),
                    admission: Default::default(),
                    // Bucket ownership is a provisioned part of M, independent of later membership.
                    buckets: (0..4096)
                        .map(|b| 2 + (b % self.spec.streams.len()) as u64)
                        .collect(),
                });
                let sec = state
                    .admission
                    .security_epoch
                    .max(admission::INITIAL_SECURITY_EPOCH);
                self.security_updates
                    .send_replace((sec, state.admission.schema));
                state.query(&MetaQuery::Directory)
            }
            MetaCommand::Close {
                term,
                round,
                ts,
                retirement,
            } => {
                let state = guard.as_mut().ok_or(DbError::WriterFenced)?;
                let a = &mut state.admission;
                let r = &mut state.recovery;
                if let Some(old) = r.retirement {
                    return if Some(old) == retirement {
                        state.query(&MetaQuery::Recovery)
                    } else {
                        Err(DbError::WriterFenced)
                    };
                }
                if retirement.is_some_and(|job| {
                    job.is_nil()
                        || state.layout.fleet.current.is_some()
                        || r.closing.is_some()
                        || a.current.is_some()
                }) {
                    return Err(DbError::ServerBusy(
                        "finish the pending publication or catalog change before retirement".into(),
                    ));
                }
                if let Some(c) = &r.closing {
                    if c.cut.round != round {
                        return Err(DbError::WriterFenced);
                    }
                    return state.query(&MetaQuery::Recovery);
                }
                if term != at.term
                    || round != a.round
                    || r.active.is_none()
                    || ts <= r.safe_ts
                    || ts >= r.limits.timestamp
                    || ts >= a.clock.next
                    || a.current.is_some_and(|id| a.jobs[&id].finished.is_empty())
                {
                    return Err(DbError::ServerBusy(
                        "cannot freeze an incomplete catalog or clock".into(),
                    ));
                }
                let groups = state
                    .layout
                    .placements
                    .iter()
                    .filter(|(id, _)| **id != META)
                    .map(|(id, g)| (*id, g.group.uuid))
                    .collect();
                let schema = if a.current.is_some_and(|id| {
                    matches!(
                        a.jobs[&id].change,
                        admission::Change::Schema { .. } | admission::Change::Rewrite { .. }
                    )
                }) {
                    a.schema.checked_add(1).ok_or(DbError::WriterFenced)?
                } else {
                    a.schema
                };
                let cut = simpledb_storage::backup::Cut {
                    identity: state.layout.identity,
                    at,
                    round,
                    timestamp: ts,
                    layout: state.layout.version,
                    schema,
                    groups,
                };
                a.round = a.round.checked_add(1).ok_or(DbError::WriterFenced)?;
                r.retirement = retirement;
                r.closing = Some(recovery::Closing {
                    cut,
                    seals: Default::default(),
                });
                state.query(&MetaQuery::Recovery)
            }
            MetaCommand::SetAutomation(op) => guard
                .as_mut()
                .ok_or(DbError::WriterFenced)?
                .set_automation(op),
            MetaCommand::Schedule(cmd) => guard
                .as_mut()
                .ok_or(DbError::WriterFenced)?
                .schedule(&self.spec, at, *cmd),
            MetaCommand::Recovery(op) => {
                let state = guard
                    .as_mut()
                    .ok_or_else(|| DbError::ServerBusy("metadata not initialized".into()))?;
                let accepted = matches!(op, RecoveryOp::Accepted(_));
                let sealed = matches!(op, RecoveryOp::Sealed { .. });
                state.recovery.apply(&state.layout, at, op)?;
                if sealed {
                    self.sealed_for.send_replace(state.admission.round);
                }
                if accepted && let Some(p) = &state.recovery.active {
                    self.publications.send_if_modified(|seq| {
                        if *seq == p.sequence {
                            return false;
                        }
                        *seq = p.sequence;
                        true
                    });
                }
                state.query(&MetaQuery::Recovery)
            }
            MetaCommand::Admission(cmd) => {
                if guard
                    .as_ref()
                    .is_some_and(|s| s.recovery.retirement.is_some())
                    && !matches!(
                        cmd,
                        admission::Command::Unpin { .. }
                            | admission::Command::UnpinBatch { .. }
                            | admission::Command::Drain(_)
                    )
                {
                    return Err(DbError::WriterFenced);
                }
                if matches!(cmd, admission::Command::Begin { .. })
                    && guard.as_ref().is_some_and(|s| {
                        s.recovery
                            .closing
                            .as_ref()
                            .is_some_and(|p| p.seals.is_empty())
                    })
                {
                    return Err(DbError::ServerBusy(
                        "catalog frozen for recovery round".into(),
                    ));
                }
                let state = guard
                    .as_mut()
                    .ok_or_else(|| DbError::ServerBusy("metadata not initialized".into()))?;
                let is_expose = matches!(cmd, admission::Command::Expose(_));
                let reply = state.admission.apply(
                    &state.layout,
                    &state.recovery,
                    at,
                    cmd,
                )?;
                if is_expose {
                    let sec = state
                        .admission
                        .security_epoch
                        .max(admission::INITIAL_SECURITY_EPOCH);
                    let schema = state.admission.schema;
                    self.security_updates.send_if_modified(|cur| {
                        if *cur == (sec, schema) {
                            return false;
                        }
                        *cur = (sec, schema);
                        true
                    });
                }
                Ok(MetaReply::Admission(Box::new(reply)))
            }
            MetaCommand::Object(op) => {
                let state = guard
                    .as_mut()
                    .ok_or_else(|| DbError::ServerBusy("metadata not initialized".into()))?;
                Ok(MetaReply::Object(Some(Box::new(state.objects.apply(
                    &state.layout,
                    at,
                    op,
                )?))))
            }
        }
    }
    fn valid_position(&self, at: Position) -> bool {
        self.spec
            .groups()
            .any(|g| g.id == META && g.uuid == at.group)
            && at.index > 0
            && at.term > 0
    }
}

#[async_trait]
impl StateMachine for MetaMachine {
    async fn apply(&self, at: Position, command: &[u8]) -> DbResult<Vec<u8>> {
        use bincode::Options as _;
        if !self.valid_position(at) {
            return Err(bad("wrong Meta group"));
        }
        let opts = bincode::options()
            .with_fixint_encoding()
            .reject_trailing_bytes();
        let cmd: MetaCommand = match opts.deserialize::<MetaCommand>(command) {
            Ok(c) if v2_meta_command_valid(&c) => c,
            v2_res => match opts.deserialize::<legacy_v1::LegacyMetaCommand>(command) {
                Ok(legacy) => MetaCommand::from(legacy),
                Err(legacy_err) => match v2_res {
                    Ok(c) => c,
                    Err(_) => return Err(bad(legacy_err)),
                },
            },
        };
        let out = bincode::serialize(&self.execute(at, cmd)).map_err(bad)?;
        self.last_applied_index
            .fetch_max(at.index, std::sync::atomic::Ordering::AcqRel);
        Ok(out)
    }
    async fn checkpoint(&self, at: Position) -> DbResult<Option<Vec<u8>>> {
        if self.image.read().as_ref().is_some_and(|s| {
            s.recovery.active.as_ref().is_some_and(|root| {
                root.through
                    .get(&at.group)
                    .is_none_or(|index| *index < at.index)
            })
        }) {
            return Ok(None);
        }
        self.backup(at).await
    }
    async fn backup(&self, at: Position) -> DbResult<Option<Vec<u8>>> {
        let image = self.image.read();
        if image.is_none()
            || self
                .last_applied_index
                .load(std::sync::atomic::Ordering::Acquire)
                > at.index
        {
            return Ok(None);
        }
        Ok(Some(bincode::serialize(&(at, &*image)).map_err(bad)?))
    }
    fn prepare_backup(
        &self,
        at: Position,
    ) -> Option<DbResult<Option<Box<dyn FnOnce() -> DbResult<Option<Vec<u8>>> + Send>>>> {
        let image = self.image.read();
        if image.is_none()
            || self
                .last_applied_index
                .load(std::sync::atomic::Ordering::Acquire)
                > at.index
        {
            return Some(Ok(None));
        }
        let snapshot = image.clone();
        drop(image);
        Some(Ok(Some(Box::new(move || {
            Ok(Some(bincode::serialize(&(at, snapshot)).map_err(bad)?))
        }))))
    }
    async fn stage(&self, at: Position, bytes: &[u8]) -> DbResult<()> {
        self.checked_image(at, bytes).map(drop)
    }
    async fn restore(&self, at: Position, bytes: &[u8]) -> DbResult<()> {
        let image = self.checked_image(at, bytes)?;
        let sealing = image
            .recovery
            .closing
            .as_ref()
            .is_some_and(|c| c.seals.is_empty());
        let ready = image.admission.round.saturating_sub(u64::from(sealing));
        let sec_pair = (
            image
                .admission
                .security_epoch
                .max(admission::INITIAL_SECURITY_EPOCH),
            image.admission.schema,
        );
        *self.image.write() = Some(image);
        self.last_applied_index
            .store(at.index, std::sync::atomic::Ordering::Release);
        self.sealed_for.send_replace(ready);
        self.security_updates.send_replace(sec_pair);
        Ok(())
    }
}
impl MetaMachine {
    fn checked_image(&self, at: Position, bytes: &[u8]) -> DbResult<Image> {
        use bincode::Options as _;
        let opts = bincode::options()
            .with_fixint_encoding()
            .reject_trailing_bytes();
        let is_valid_v2 = |i: &Option<Image>| {
            i.as_ref()
                .is_none_or(|img| v2_image_valid(img) && img.layout.validate(&self.spec).is_ok())
        };
        let (pos, image): (Position, Option<Image>) = opts
            .deserialize::<(Position, Option<Image>)>(bytes)
            .ok()
            .filter(|(_, i)| is_valid_v2(i))
            .or_else(|| {
                opts.deserialize::<(Position, Option<LegacyImage>)>(bytes)
                    .ok()
                    .map(|(p, i)| (p, i.map(Image::from)))
                    .filter(|(_, i)| is_valid_v2(i))
            })
            .or_else(|| {
                opts.deserialize::<(Position, Option<legacy_v1::LegacyV1Image>)>(bytes)
                    .ok()
                    .map(|(p, i)| (p, i.map(Image::from)))
            })
            .map(Ok)
            .unwrap_or_else(|| {
                opts.deserialize::<(Position, Option<legacy_v1::LegacyV0Image>)>(bytes)
                    .map(|(p, i)| (p, i.map(Image::from)))
                    .map_err(bad)
            })?;
        let image = image.ok_or_else(|| bad("empty meta checkpoint"))?;
        image.layout.validate(&self.spec)?;
        if image.buckets.len() != 4096
            || image
                .buckets
                .iter()
                .any(|b| *b == META || !image.layout.placements.contains_key(b))
        {
            return Err(bad("invalid replay map"));
        }
        if !self.valid_position(at) || pos != at || image.layout.initialized.index > at.index {
            return Err(bad("incorrect Meta checkpoint position"));
        }
        Ok(image)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn only_complete_seals_wake_the_next_round_before_publication() {
        use simpledb_storage::backup::{Cut, Seal};
        let spec = Arc::new(
            ClusterSpec::parse(include_bytes!(
                "../../../deploy/native/cluster.example.json"
            ))
            .unwrap(),
        );
        let machine = MetaMachine::new(spec.clone());
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 2,
        };
        machine
            .execute(
                at,
                MetaCommand::Bootstrap {
                    lineage: Uuid::new_v4(),
                    id: spec.bootstrap_id,
                    digest: spec.digest(),
                },
            )
            .unwrap();
        let groups = spec
            .groups()
            .skip(1)
            .map(|g| (g.id, g.uuid))
            .collect::<BTreeMap<_, _>>();
        let authority = Position { index: 3, ..at };
        {
            let mut state = machine.image.write();
            let state = state.as_mut().unwrap();
            state.admission.round = 2;
            state.recovery.closing = Some(recovery::Closing {
                cut: Cut {
                    identity: spec.identity,
                    at: authority,
                    round: 1,
                    timestamp: 100,
                    layout: 1,
                    schema: 1,
                    groups: groups.clone(),
                },
                seals: BTreeMap::new(),
            });
        }
        let mut signals = machine.seal_updates();
        let published = machine.publications();
        let incomplete = MetaCommand::Recovery(RecoveryOp::Sealed {
            round: 1,
            seals: BTreeMap::new(),
        });
        assert!(
            machine
                .execute(Position { index: 4, ..at }, incomplete)
                .is_err()
        );
        assert!(!signals.has_changed().unwrap());
        let seals = groups
            .into_iter()
            .map(|(id, group)| {
                (
                    id,
                    Seal {
                        bytes: 0,
                        at: Position {
                            group,
                            index: 8,
                            term: 1,
                        },
                        lsn: 1,
                        round: 1,
                        authority,
                    },
                )
            })
            .collect();
        let pos = Position { index: 5, ..at };
        machine
            .execute(
                pos,
                MetaCommand::Recovery(RecoveryOp::Sealed { round: 1, seals }),
            )
            .unwrap();
        assert_eq!(*signals.borrow_and_update(), 2);
        assert!(!published.has_changed().unwrap());
        let snapshot = machine.backup(pos).await.unwrap().unwrap();
        machine.unmount();
        assert_eq!(*signals.borrow_and_update(), 0);
        machine.restore(pos, &snapshot).await.unwrap();
        assert_eq!(*machine.seal_updates().borrow(), 2);
    }

    #[tokio::test]
    async fn bootstrap_is_idempotent_and_snapshots_are_bound() {
        let spec = Arc::new(
            ClusterSpec::parse(include_bytes!(
                "../../../deploy/native/cluster.example.json"
            ))
            .unwrap(),
        );
        let machine = MetaMachine::new(spec.clone());
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 2,
        };
        let again = Position { index: 3, ..at };
        let cmd = MetaCommand::Bootstrap {
            lineage: Uuid::new_v4(),
            id: spec.bootstrap_id,
            digest: spec.digest(),
        };
        let bin = bincode::serialize(&cmd).unwrap();
        assert_eq!(
            machine.apply(at, &bin).await.unwrap(),
            machine.apply(again, &bin).await.unwrap()
        );
        assert!(
            machine
                .execute(
                    again,
                    MetaCommand::Bootstrap {
                        lineage: Uuid::new_v4(),
                        id: Uuid::new_v4(),
                        digest: spec.digest()
                    }
                )
                .is_err()
        );
        let snap = machine.checkpoint(again).await.unwrap().unwrap();
        let copy = MetaMachine::new(spec.clone());
        assert!(copy.restore(at, &snap).await.is_err());
        copy.restore(again, &snap).await.unwrap();
        assert_eq!(copy.image.read().as_ref().unwrap().layout.initialized, at);
    }

    #[tokio::test]
    async fn restore_accepts_legacy_bincode_snapshot_without_security_epoch() {
        #[derive(Serialize)]
        struct LegacyAdmissionOut {
            clock: simpledb_tso::native::Clock,
            round: u64,
            schema: u64,
            gc: u64,
            floors: BTreeMap<Uuid, u64>,
            current: Option<Uuid>,
            jobs: BTreeMap<Uuid, admission::Job>,
            readers: BTreeMap<Uuid, (Uuid, u64)>,
            revoked: std::collections::BTreeSet<Uuid>,
            drained: std::collections::BTreeSet<Uuid>,
            definitions: BTreeMap<u64, Vec<u8>>,
            history: std::collections::VecDeque<admission::Delta>,
        }
        #[derive(Serialize)]
        struct LegacyImageOut {
            history: BTreeMap<Uuid, membership::Job>,
            layout: Directory,
            recovery: Recovery,
            objects: Objects,
            admission: LegacyAdmissionOut,
            buckets: Vec<u64>,
        }

        let spec = Arc::new(
            ClusterSpec::parse(include_bytes!(
                "../../../deploy/native/cluster.example.json"
            ))
            .unwrap(),
        );
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 2,
        };
        let mut recovery = Recovery::new(&spec, Uuid::new_v4());
        recovery.active = Some(simpledb_common::native::Published {
            strict_delta: false,
            identity: spec.identity,
            sequence: 1,
            round: 1,
            manifest: [7; 32],
            through: Default::default(),
        });
        let legacy = LegacyImageOut {
            history: Default::default(),
            layout: Directory::initial(&spec, at),
            recovery,
            objects: Objects::default(),
            admission: LegacyAdmissionOut {
                clock: Default::default(),
                round: 3,
                schema: 9,
                gc: 0,
                floors: Default::default(),
                current: None,
                jobs: Default::default(),
                readers: Default::default(),
                revoked: Default::default(),
                drained: Default::default(),
                definitions: Default::default(),
                history: Default::default(),
            },
            buckets: (0..4096)
                .map(|b| 2 + (b % spec.streams.len()) as u64)
                .collect(),
        };
        let legacy_bytes = bincode::serialize(&(at, Some(legacy))).unwrap();

        let machine = MetaMachine::new(spec);
        machine.restore(at, &legacy_bytes).await.unwrap();
        let snap = machine.lease_snapshot().unwrap();
        assert_eq!(snap.security_epoch, admission::INITIAL_SECURITY_EPOCH);
        assert_eq!(snap.catalog_version, 9);
        assert_eq!(snap.round, 3);
        assert_eq!(
            *machine.security_updates().borrow(),
            (admission::INITIAL_SECURITY_EPOCH, 9)
        );
    }

    #[tokio::test]
    async fn restore_and_decode_directory_accept_legacy_fixed_three_voter_bincode() {
        use std::collections::BTreeSet;
        #[derive(Serialize)]
        struct LegacyGroupOut {
            id: u64,
            uuid: Uuid,
            name: String,
            voters: [u64; 3],
        }
        #[derive(Serialize)]
        struct LegacyPlacementOut {
            group: LegacyGroupOut,
            epoch: u64,
            peers: BTreeMap<u64, u64>,
        }
        #[derive(Serialize)]
        struct LegacyRepairOut {
            group: u64,
            peer: u64,
            source: u64,
            witnesses: [u64; 2],
            term: u64,
            leader: u64,
            meta_term: u64,
            elapsed_ms: u64,
            observations: u64,
            cause: membership::Failure,
        }
        #[derive(Serialize)]
        #[allow(dead_code)]
        enum LegacyIntentOut {
            Join(Node),
            Drain(u64),
            Maintain(membership::Maintenance),
            Repair(LegacyRepairOut),
            Balance(membership::Balance),
        }
        #[derive(Serialize)]
        struct LegacyRequestOut {
            job: Uuid,
            expected: u64,
            intent: LegacyIntentOut,
        }
        #[derive(Serialize)]
        struct LegacyJobOut {
            request: LegacyRequestOut,
            accepted: Position,
            phase: membership::Phase,
            changes: Vec<membership::Move>,
            completed: Vec<Position>,
            reserved: BTreeMap<u64, u64>,
            cancel: bool,
            unavailable: Option<u64>,
            stop: Option<membership::Stop>,
            window: Option<Box<membership::Window>>,
            election: Option<membership::Election>,
            finished: Option<Position>,
        }
        #[derive(Serialize)]
        struct LegacyFleetOut {
            revision: u64,
            repairs: u64,
            control: membership::Control,
            last_repair: Option<Uuid>,
            failed_stores: BTreeSet<Uuid>,
            next_peer: u64,
            current: Option<LegacyJobOut>,
            retired: BTreeMap<u64, membership::Stop>,
            invalid_peers: BTreeSet<(u64, u64)>,
        }
        #[derive(Serialize)]
        struct LegacyDirectoryOut {
            identity: Identity,
            bootstrap_id: Uuid,
            digest: [u8; 32],
            initialized: Position,
            mode: Mode,
            default_cell: String,
            nodes: BTreeMap<u64, Node>,
            fleet: LegacyFleetOut,
            placements: BTreeMap<u64, LegacyPlacementOut>,
            version: u64,
        }
        #[derive(Serialize)]
        struct LegacyV1ImageOut {
            history: BTreeMap<Uuid, LegacyJobOut>,
            layout: LegacyDirectoryOut,
            recovery: Recovery,
            objects: Objects,
            admission: admission::Admission,
            buckets: Vec<u64>,
        }
        #[derive(Serialize)]
        enum LegacyScheduleCommandOut {
            Submit(LegacyRequestOut, membership::Resources),
        }
        #[derive(Serialize)]
        #[allow(dead_code)]
        enum LegacyMetaCommandOut {
            Bootstrap {
                id: Uuid,
                digest: [u8; 32],
                lineage: Uuid,
            },
            Schedule(Box<LegacyScheduleCommandOut>),
        }

        // Construct a 4-node 3-voter spec where EVERY group starts with node 2 (`[2, 3, 1]`),
        // exercising the exact 24-byte `[2, 3, 1]` == `Vec` len=2 + `[3, 1]` bincode ambiguity
        // AND the 16-byte `[1, 2]` == `Vec` len=1 + `[2]` ambiguity on `Repair.witnesses`.
        let mut raw_spec = ClusterSpec::parse(include_bytes!(
            "../../../deploy/native/cluster.example.json"
        ))
        .unwrap();
        let mut n4 = raw_spec.nodes[0].clone();
        n4.id = 4;
        n4.store_id = Uuid::new_v4();
        n4.host = "db-4".into();
        n4.zone = Some("zone-4".into());
        n4.sql = "http://127.0.0.1:19004".into();
        n4.internal = "http://127.0.0.1:19104".into();
        raw_spec.nodes.push(n4);
        raw_spec.meta = vec![2, 3, 1];
        raw_spec.streams = BTreeMap::from([
            ("ls-0".into(), vec![2, 3, 1]),
            ("ls-1".into(), vec![2, 3, 1]),
        ]);
        raw_spec.validate().unwrap();
        let spec = Arc::new(raw_spec);
        let at = Position {
            group: spec.groups().next().unwrap().uuid,
            term: 1,
            index: 4,
        };
        let dir = Directory::initial(&spec, at);
        let job_id = Uuid::new_v4();
        let legacy_repair = || LegacyRepairOut {
            group: META,
            peer: 3,
            source: 3,
            witnesses: [1, 2],
            term: 1,
            leader: 1,
            meta_term: 1,
            elapsed_ms: 60_000,
            observations: 3,
            cause: membership::Failure::Offline,
        };
        let legacy_job = LegacyJobOut {
            request: LegacyRequestOut {
                job: job_id,
                expected: 1,
                intent: LegacyIntentOut::Repair(legacy_repair()),
            },
            accepted: at,
            phase: membership::Phase::Completed,
            changes: vec![],
            completed: vec![],
            reserved: Default::default(),
            cancel: false,
            unavailable: None,
            stop: None,
            window: None,
            election: None,
            finished: Some(at),
        };
        let legacy_dir = LegacyDirectoryOut {
            identity: dir.identity,
            bootstrap_id: dir.bootstrap_id,
            digest: dir.digest,
            initialized: dir.initialized,
            mode: dir.mode,
            default_cell: dir.default_cell.clone(),
            nodes: dir.nodes.clone(),
            fleet: LegacyFleetOut {
                revision: dir.fleet.revision,
                repairs: 1,
                control: dir.fleet.control.clone(),
                last_repair: Some(job_id),
                failed_stores: Default::default(),
                next_peer: dir.fleet.next_peer,
                current: None,
                retired: Default::default(),
                invalid_peers: Default::default(),
            },
            placements: dir
                .placements
                .iter()
                .map(|(&k, p)| {
                    (
                        k,
                        LegacyPlacementOut {
                            group: LegacyGroupOut {
                                id: p.group.id,
                                uuid: p.group.uuid,
                                name: p.group.name.clone(),
                                voters: p.group.voters.clone().try_into().unwrap(),
                            },
                            epoch: p.epoch,
                            peers: p.peers.clone(),
                        },
                    )
                })
                .collect(),
            version: dir.version,
        };
        let legacy_dir_bytes = bincode::serialize(&legacy_dir).unwrap();
        let decoded_dir = decode_directory(&legacy_dir_bytes, 64 << 20).unwrap();
        decoded_dir.validate(&spec).unwrap();
        assert_eq!(decoded_dir.placements[&META].group.voters, vec![2, 3, 1]);
        assert_eq!(decoded_dir.placements[&2].group.voters, vec![2, 3, 1]);

        let mut rec = Recovery::new(&spec, Uuid::new_v4());
        rec.active = Some(simpledb_common::native::Published {
            identity: spec.identity,
            sequence: 1,
            round: 1,
            strict_delta: false,
            through: Default::default(),
            manifest: [7; 32],
        });
        let legacy_img = LegacyV1ImageOut {
            history: BTreeMap::from([(job_id, legacy_job)]),
            layout: legacy_dir,
            recovery: rec,
            objects: Objects::default(),
            admission: Default::default(),
            buckets: (0..4096)
                .map(|b| 2 + (b % spec.streams.len()) as u64)
                .collect(),
        };
        let legacy_snap = bincode::serialize(&(at, Some(legacy_img))).unwrap();
        let machine = MetaMachine::new(spec.clone());
        machine.restore(at, &legacy_snap).await.unwrap();
        let MetaReply::Directory(restored_dir) = machine.query(&MetaQuery::Directory).unwrap()
        else {
            panic!("expected restored Directory");
        };
        assert_eq!(restored_dir.placements[&META].group.voters, vec![2, 3, 1]);
        let MetaReply::Job(Some(restored_job)) = machine.query(&MetaQuery::Job(job_id)).unwrap()
        else {
            panic!("expected restored historical repair job");
        };
        let membership::Intent::Repair(rep) = restored_job.request.intent else {
            panic!("expected Repair intent");
        };
        assert_eq!(rep.witnesses, vec![1, 2]);

        // Replay a legacy MetaCommand::Schedule(Submit(Repair { witnesses: [1, 2] })) through MetaMachine::apply!
        let wal_job_id = Uuid::new_v4();
        let legacy_cmd = LegacyMetaCommandOut::Schedule(Box::new(LegacyScheduleCommandOut::Submit(
            LegacyRequestOut {
                job: wal_job_id,
                expected: restored_dir.fleet.revision,
                intent: LegacyIntentOut::Repair(legacy_repair()),
            },
            membership::Resources {
                degraded: false,
                free: BTreeMap::from([(4, spec.dr.reserve_disk_bytes + (4 << 20))]),
                bytes: BTreeMap::new(),
            },
        )));
        let raw_wal = bincode::serialize(&legacy_cmd).unwrap();
        let next_pos = Position {
            index: at.index + 1,
            ..at
        };
        let reply_bytes = machine.apply(next_pos, &raw_wal).await.unwrap();
        let reply: DbResult<MetaReply> = bincode::deserialize(&reply_bytes).unwrap();
        let MetaReply::Job(Some(replayed_job)) = reply.unwrap() else {
            panic!("expected replayed legacy Repair job to succeed");
        };
        assert_eq!(replayed_job.request.job, wal_job_id);
        let membership::Intent::Repair(replayed_rep) = replayed_job.request.intent else {
            panic!("expected Repair intent");
        };
        assert_eq!(replayed_rep.witnesses, vec![1, 2]);
    }
}
