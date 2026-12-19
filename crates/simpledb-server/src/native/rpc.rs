//! A single implementation of local and authenticated remote group requests.
use super::*;
use axum::{
    Router,
    extract::{DefaultBodyLimit, State},
    http::StatusCode,
    routing::{get, post},
};
use bytes::Bytes;
use parking_lot::RwLock;
use serde::{Deserialize, Serialize};
use simpledb_catalog::native::{Directory, MetaCommand, MetaQuery, MetaReply};
use simpledb_consensus::Status;
use simpledb_storage::engine::native::{
    ResultData,
    transaction::{Status as TransactionStatus, Step},
};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::sync::Semaphore;

mod diagnostics;

const RPC: &str = "/internal/v1/cluster";
const MAX: usize = (36 << 20) + 64;

#[derive(Serialize, Deserialize)]
pub(super) enum Call {
    Info,
    Barrier(u64),
    Retire(uuid::Uuid),
    Admin(membership::Administration),
    Handoff {
        group: u64,
        job: uuid::Uuid,
        revision: u64,
    },
    Quiesce {
        job: uuid::Uuid,
        resume: bool,
    },
    Configuration(u64, simpledb_common::native::Position),
    Confirm {
        failure: simpledb_catalog::native::membership::Repair,
        revision: u64,
    },
    Query(MetaQuery),
    Time(Demand),
    Change(MetaCommand),
    DataRead(u64, DataRead),
    DataWrite(u64, simpledb_storage::engine::native::Action),
    Collect(Collect),
    Conditional(u64, Box<Step>, Bytes),
}
impl Call {
    fn mutates(&self) -> bool {
        matches!(
            self,
            Self::Change(_)
                | Self::DataWrite(..)
                | Self::Conditional(..)
                | Self::Retire(_)
                | Self::Collect(Collect { apply: true, .. })
                | Self::Admin(
                    membership::Administration::Submit { preview: false, .. }
                        | membership::Administration::Cancel { .. }
                        | membership::Administration::SetAutomation(_)
                )
                | Self::Handoff { .. }
                | Self::Quiesce { .. }
        )
    }
}
#[derive(Serialize, Deserialize)]
pub(super) enum Reply {
    Info(Box<Info>),
    Barrier(simpledb_common::native::Position),
    Admin(Box<membership::Report>),
    Handoff(simpledb_catalog::native::membership::Evidence),
    Quiesced(uuid::Uuid),
    Configuration(Vec<u8>),
    Confirmed,
    Meta(MetaReply),
    Redirect(u64),
    Time(simpledb_tso::native::Ticket),
    Data(DataReply),
    Collected(CollectionReport),
}
#[derive(Serialize, Deserialize, Debug)]
pub struct Info {
    pub pod: Option<simpledb_catalog::native::membership::Pod>,
    pub native_format: u32,
    pub node: u64,
    pub store_id: uuid::Uuid,
    pub instance: uuid::Uuid,
    pub revision: u64,
    pub available: u64,
    pub disk: u64,
    /// Cumulative CPU microseconds and the effective quota in millicores.
    pub cpu: Option<(u64, u64)>,
    pub copy: simpledb_consensus::CopyStats,
    pub bytes: BTreeMap<u64, u64>,
    pub scheduler_blocked: Option<String>,
    pub restoring: std::collections::BTreeSet<u64>,
    pub mount_errors: BTreeMap<u64, String>,
    pub identity: simpledb_common::native::Identity,
    #[serde(serialize_with = "diagnostics::groups")]
    pub groups: Vec<Status>,
    pub baseline: Baseline,
    #[serde(default, serialize_with = "diagnostics::options")]
    pub optimizations: super::Optimizations,
    #[serde(default)]
    pub read_replies: u64,
    #[serde(default)]
    pub archive: simpledb_storage::backup::archive::ArchiveMetrics,
    pub meta_sync: Option<simpledb_consensus::SyncStats>,
    pub data_sync: Option<simpledb_consensus::SyncStats>,
    pub clock: ClockStats,
    pub objects: simpledb_storage::store::ObjectStoreMetricsSnapshot,
    pub pipelines: BTreeMap<u64, data::Measurements>,
    pub lsm: BTreeMap<u64, data::LsmStatus>,
    pub memory: Option<simpledb_common::MemoryArbiterSnapshot>,
    pub streams: BTreeMap<u64, simpledb_storage::engine::native::Frontier>,
    pub meta_initialized: bool,
    pub sql_ready: bool,
    pub recovery: Option<simpledb_catalog::native::recovery::Recovery>,
}

pub(super) struct Dispatch {
    hints: RwLock<BTreeMap<u64, u64>>,
    permits: Semaphore,
}
impl Dispatch {
    pub(super) fn invalidate(&self, group: u64) {
        self.hints.write().remove(&group);
    }
    pub(super) fn refresh(&self, prior: Option<&Directory>, d: &Directory) {
        let mut h = self.hints.write();
        h.retain(|g, n| {
            d.placements
                .get(g)
                .is_some_and(|p| p.peers.values().any(|host| host == n))
        });
        for (&g, &(peer, term)) in &d.fleet.control.verified_leaders {
            if prior.and_then(|old| old.fleet.control.verified_leaders.get(&g))
                != Some(&(peer, term))
                && let Some(&n) = d.placements.get(&g).and_then(|p| p.peers.get(&peer))
            {
                h.insert(g, n);
            }
        }
    }
    pub fn new() -> Self {
        Self {
            hints: Default::default(),
            permits: Semaphore::new(256),
        }
    }
}
pub(super) fn encode<T: Serialize>(t: &T) -> DbResult<Vec<u8>> {
    bincode::serialize(t).map_err(crate::int_err)
}
pub(super) fn decode<T: serde::de::DeserializeOwned>(b: &[u8]) -> DbResult<T> {
    bincode::deserialize(b).map_err(crate::cor_err)
}
fn wrong() -> DbError {
    crate::cor_err("unexpected group reply")
}

// The outer error describes delivery. Once a peer returned a signed
// application result, never replace its backpressure or retry guidance
// with a later transport failure against a different voter.
pub(super) async fn remote(net: &Network, node: u64, cmd: &Call) -> DbResult<DbResult<Reply>> {
    let buf = encode(cmd)?;
    let ttl = if matches!(cmd, Call::DataRead(_, DataRead::Compute { .. })) {
        32
    } else {
        6
    };
    let reply = net
        .call(node, RPC, &buf, Duration::from_secs(ttl))
        .await
        .map_err(|e| {
            if cmd.mutates() {
                DbError::CommitOutcomeUnknown(format!("internal RPC to {node}: {e}"))
            } else {
                crate::busy_err(e)
            }
        })?;
    if matches!(cmd, Call::Info) {
        diagnostics::decode_info(&reply)
    } else {
        decode::<DbResult<Reply>>(&reply)
    }
}
/// Administrative commands address M using a member list that may include
/// retired seeds. Retry delivery only for calls with durable job identities.
pub(super) async fn meta_admin(net: &Network, cmd: Call) -> DbResult<Reply> {
    let mut last = crate::busy_err("no responding M leader");
    let mut candidates = net.nodes();
    candidates.reverse();
    let mut visited = std::collections::BTreeSet::new();
    while let Some(id) = candidates.pop() {
        if id == 0 || !visited.insert(id) {
            continue;
        }
        match remote(net, id, &cmd).await {
            Ok(Ok(Reply::Redirect(next))) => candidates.push(next),
            Ok(result) => return result,
            Err(e) => last = e,
        }
    }
    Err(last)
}
pub async fn inspect(net: &Network, id: u64) -> DbResult<Info> {
    match remote(net, id, &Call::Info).await?? {
        Reply::Info(info) => Ok(*info),
        _ => Err(wrong()),
    }
}
async fn accept(
    State(cluster): State<Arc<Cluster>>,
    leaf: Option<axum::Extension<[u8; 32]>>,
    frame: Bytes,
) -> Result<Vec<u8>, StatusCode> {
    let req = cluster
        .net
        .verify(RPC, frame, leaf)
        .map_err(|_| StatusCode::FORBIDDEN)?;
    let call: Call = decode(&req.body).map_err(|_| StatusCode::BAD_REQUEST)?;
    let result = cluster.execute(&call).await;
    let body = match &result {
        Ok(Reply::Info(info)) => diagnostics::encode_info(&result, info),
        _ => encode(&result),
    }
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(cluster.net.reply(RPC, &req, &body))
}

impl Cluster {
    pub(super) fn router(self: &Arc<Self>) -> Router {
        self.net.router().merge(
            Router::new()
                .route(RPC, post(accept))
                .route("/live", get(|| async { "ok" }))
                .layer(DefaultBodyLimit::max(MAX))
                .with_state(self.clone()),
        )
    }
    pub fn info(&self) -> Info {
        let groups = self.net.peers().iter().map(|p| p.status()).collect();
        let mut bytes = self.data.sizes();
        if let Some(p) = &self._meta_pool {
            bytes.insert(META, p.journal().bytes());
        }
        Info {
            pod: self.pod,
            native_format: simpledb_catalog::native::membership::NATIVE_FORMAT,
            store_id: self.member.store_id,
            instance: self.clock.instance(),
            available: fs2::available_space(&self.volume.path).unwrap_or_default(),
            disk: fs2::total_space(&self.volume.path).unwrap_or_default(),
            cpu: simpledb_common::cgroup::cpu_usage()
                .map(|(us, cores)| (us, (cores * 1000.0).round() as u64)),
            bytes,
            copy: self.net.copy_budget().stats(),
            revision: self.topology.revision(),
            scheduler_blocked: self.topology.blocked.read().clone(),
            restoring: self.topology.restoring.read().clone(),
            mount_errors: self.topology.mount_errors.read().clone(),
            streams: self.data.cursors(),
            node: self.net.local(),
            identity: self.spec.identity,
            groups,
            baseline: self.baseline,
            optimizations: self.optimizations,
            read_replies: self.net.read_reply_count(),
            archive: self.archive_metrics(),
            meta_sync: self._meta_pool.as_ref().map(|p| p.journal().sync_stats()),
            data_sync: self.data.sync_stats(),
            pipelines: self.data.pipelines(),
            lsm: self.data.lsm(),
            memory: self.data.queries.global_budget().map(|b| b.snapshot()),
            clock: self.clock_stats(),
            objects: self.data.objects(),
            sql_ready: self.accepts_sql()
                && self.sql_ready.load(std::sync::atomic::Ordering::Acquire)
                && !matches!(self.meta.query(&MetaQuery::Recovery),Ok(MetaReply::Recovery(r)) if r.retirement.is_some()),
            recovery: if let Ok(MetaReply::Recovery(r)) = self.meta.query(&MetaQuery::Recovery) {
                Some(*r)
            } else {
                None
            },
            meta_initialized: matches!(
                self.meta.query(&MetaQuery::Directory),
                Ok(MetaReply::Directory(_))
            ),
        }
    }
    pub fn mark_sql_ready(&self, ready: bool) {
        self.sql_ready
            .store(ready, std::sync::atomic::Ordering::Release);
    }
    async fn execute(&self, cmd: &Call) -> DbResult<Reply> {
        let _slot = self
            .dispatch
            .permits
            .try_acquire()
            .map_err(|_| crate::busy_err("busy group endpoint"))?;
        if matches!(cmd, Call::Info) {
            return Ok(Reply::Info(Box::new(self.info())));
        }
        if let Call::Confirm { failure, revision } = cmd {
            self.confirm(failure, *revision).await?;
            return Ok(Reply::Confirmed);
        }
        if let Call::Quiesce { job, resume } = cmd {
            return Ok(Reply::Quiesced(
                Box::pin(self.quiesce(*job, *resume)).await?,
            ));
        }
        let id = match cmd {
            Call::Barrier(group) | Call::Handoff { group, .. } | Call::Configuration(group, _) => {
                *group
            }
            Call::DataRead(id, _) | Call::DataWrite(id, _) | Call::Conditional(id, ..) => *id,
            _ => META,
        };
        let Some(peer) = self.net.peer(id) else {
            return Ok(Reply::Redirect(0));
        };
        let status = peer.status();
        if !status.is_leader() {
            return Ok(Reply::Redirect(
                self.net.node(id, status.leader).unwrap_or(0),
            ));
        }
        if !status.serving {
            // Neither the outgoing leader nor a freshly elected leader that
            // has yet to apply its term can safely accept this new request.
            return Ok(Reply::Redirect(
                status
                    .transferring_to
                    .and_then(|p| self.net.node(id, p))
                    .unwrap_or(0),
            ));
        }
        match cmd {
            Call::Info | Call::Confirm { .. } | Call::Quiesce { .. } => unreachable!(),
            Call::Barrier(_) => Ok(Reply::Barrier(peer.read_index().await?)),
            Call::Admin(req) => Ok(Reply::Admin(Box::new(Box::pin(self.admin(req)).await?))),
            Call::Handoff { job, revision, .. } => Ok(Reply::Handoff(
                Box::pin(self.handoff(&peer, *job, *revision)).await?,
            )),
            Call::Retire(job) => Ok(Reply::Meta(Box::pin(self.begin_retirement(*job)).await?)),
            Call::Collect(request) => Ok(Reply::Collected(Box::pin(self.collect(*request)).await?)),
            Call::Time(d) => Ok(Reply::Time(self.clock.request(*d).await?)),
            Call::DataRead(_, q) => Ok(Reply::Data(self.local_read(id, &peer, q).await?)),
            Call::DataWrite(_, action) => Ok(Reply::Data(
                self.local_write(id, &peer, action.clone()).await?,
            )),
            Call::Conditional(_, step, key) => Ok(Reply::Data(
                self.local_conditional(id, &peer, *step.clone(), key.clone())
                    .await?,
            )),
            Call::Configuration(_, at) => {
                Ok(Reply::Configuration(peer.configuration_at(*at).await?))
            }
            Call::Query(q) => {
                let at = peer.read_index().await?;
                let result = self.meta.query(q)?;
                if !peer.status().is_leader() || peer.status().term != at.term {
                    return Err(crate::busy_err("metadata leadership changed"));
                }
                Ok(Reply::Meta(result))
            }
            Call::Change(c) => {
                let ack = peer.propose(encode(c)?).await?;
                Ok(Reply::Meta(decode::<DbResult<MetaReply>>(&ack.result)??))
            }
        }
    }
    pub(super) async fn route(&self, group: u64, cmd: &Call) -> DbResult<Reply> {
        // Retry only redirects before dispatch. In particular, a transport
        // error after a write and a signed application result return unchanged.
        let mut retry = [5, 15, 40].into_iter();
        loop {
            let leader = self
                .net
                .peer(group)
                .and_then(|p| self.net.node(group, p.status().leader))
                .or_else(|| self.dispatch.hints.read().get(&group).copied());
            let mut targets = self.net.targets(group);
            if group == META {
                // A non-voter may only have an old seed list. Any still known
                // server can redirect it to the latest leader.
                let mut others = self.net.nodes();
                others.retain(|n| !targets.contains(n));
                targets.extend(others);
            }
            targets.reverse();
            if let Some(n) = leader {
                targets.push(n);
            }
            let mut attempted = std::collections::BTreeSet::new();
            let mut unreachable = None;
            while let Some(node) = targets.pop() {
                if node == 0 || !attempted.insert(node) {
                    continue;
                }
                let reply = if node == self.net.local() {
                    self.execute(cmd).await
                } else {
                    match remote(&self.net, node, cmd).await {
                        Ok(r) => r,
                        Err(e @ DbError::ServerBusy(_)) => {
                            unreachable = Some(e);
                            continue;
                        }
                        Err(e) => return Err(e),
                    }
                };
                match reply {
                    Ok(Reply::Redirect(n)) => targets.push(n),
                    Ok(reply) => {
                        self.dispatch.hints.write().insert(group, node);
                        return Ok(reply);
                    }
                    Err(e) => return Err(e),
                }
            }
            self.dispatch.invalidate(group);
            if let Some(e) = unreachable {
                return Err(e);
            }
            let Some(delay) = retry.next() else {
                return Err(crate::busy_err(format!(
                    "group {group} has no available leader"
                )));
            };
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
    }
    pub(crate) async fn conditional_start(
        &self,
        group: u64,
        step: Step,
        key: Bytes,
    ) -> DbResult<TransactionStatus> {
        match self
            .route(group, &Call::Conditional(group, Box::new(step), key))
            .await?
        {
            Reply::Data(DataReply::Applied(ResultData::Transaction(status))) => Ok(*status),
            _ => Err(wrong()),
        }
    }
    pub async fn read_meta(&self, q: MetaQuery) -> DbResult<MetaReply> {
        match self.route(META, &Call::Query(q)).await? {
            Reply::Meta(r) => Ok(r),
            _ => Err(wrong()),
        }
    }
    pub async fn write_meta(&self, c: MetaCommand) -> DbResult<MetaReply> {
        match self.route(META, &Call::Change(c)).await? {
            Reply::Meta(r) => Ok(r),
            _ => Err(wrong()),
        }
    }
    pub async fn directory(&self) -> DbResult<simpledb_catalog::native::Directory> {
        match self.read_meta(MetaQuery::Directory).await? {
            MetaReply::Directory(layout) => {
                layout.validate(&self.spec)?;
                Ok(*layout)
            }
            MetaReply::Pending => Err(crate::busy_err("cluster is initializing")),
            _ => Err(wrong()),
        }
    }
}
