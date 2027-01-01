//! Fused native cluster. Bootstrap and normal restart are separate operations.
mod optimizations;
pub use optimizations::Optimizations;
mod backup;
mod clock;
pub mod compute;
pub mod locks;
mod cut;
mod data;
mod ddl;
mod gc;
pub use gc::{Collect, CollectionReport, collect_native};
pub mod membership;
pub mod receipt;
mod replay;
mod restore;
pub use restore::{
    Isolation, RecoveryPlan, RestoreReport, inspect_archive, inspect_archive_with_store,
    restore_native, retire_native,
};
mod strict;
pub use clock::{
    ClockStats, CommitGuard, DEFAULT_META_LEASE_TTL, Demand, MetaLeaseState, Snapshot,
    TenantFenceHook,
};
pub use replay::{
    Rebuild, VerifiedBase, replay_archive, replay_archive_with_store, verify_baseline,
};
mod rpc;
pub use data::{DataRead, DataReply, FastWriteOp};
mod volume;
pub use rpc::{
    INTERNAL_SECURITY_PATH, Info, RpcMetricsSnapshot, SecurityRpcRequest, SecurityRpcResponse,
    inspect,
};
use simpledb_catalog::native::{MetaCommand, MetaMachine, MetaQuery, MetaReply};
use simpledb_common::{
    DbError, DbResult,
    config::{ClientTlsConfig, TlsConfig},
    native::{ClusterSpec, META},
};
pub use simpledb_consensus::transport::Network;
use simpledb_consensus::{Pool, Replica, Settings};
use std::{net::SocketAddr, path::PathBuf, sync::Arc, time::Duration};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};
use volume::Volume;

pub struct Options {
    pub node: u64,
    pub spec: Arc<ClusterSpec>,
    pub dir: PathBuf,
    pub bootstrap: bool,
    pub internal_bind: Option<SocketAddr>,
    pub key: Vec<u8>,
    pub tls: Option<TlsConfig>,
}
/// Diagnostic controls only. All profiles use the same durability and gates.
#[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct Baseline {
    pub write: bool,
    pub read: bool,
    pub sync: bool,
    pub clock: bool,
    pub reader: bool,
    pub two_phase: bool,
    pub round: bool,
    pub strict: bool,
    pub broadcast: bool,
    pub immediate: bool,
    pub separate_point: bool,
}
impl Baseline {
    fn from_env() -> DbResult<Self> {
        let mut b = Self::default();
        for flag in std::env::var("SIMPLEDB_NATIVE_BASELINE")
            .unwrap_or_default()
            .split(',')
        {
            match flag.trim() {
                "write" => b.write = true,
                "read" => b.read = true,
                "sync" => b.sync = true,
                "clock" => b.clock = true,
                "reader" => b.reader = true,
                "2pc" => b.two_phase = true,
                "round" => b.round = true,
                "strict" => b.strict = true,
                "broadcast" => b.broadcast = true,
                "immediate" => b.immediate = true,
                "separate_point" => b.separate_point = true,
                "" => {}
                _ => {
                    return Err(crate::sem_err(format!(
                        "unknown native baseline option {flag}"
                    )));
                }
            }
        }
        Ok(b)
    }
    fn settings(self) -> Settings {
        Settings {
            batch_reads: !self.read,
            batch_proposals: !self.write,
            ..Default::default()
        }
    }
}
/// Maximum number of background 2PC `Step::Resolve` / `Step::Decide` steps
/// coalesced into a single `Action::Wave` Raft proposal.
pub const BG_STEP_BATCH_MAX: usize = 64;
/// Maximum linger duration spent coalescing background `Step::Resolve` / `Step::Decide`
/// steps before dispatching an `Action::Wave`.
pub const BG_STEP_BATCH_LINGER: Duration = Duration::from_millis(4);

type ResolveBatchItem = (
    simpledb_storage::engine::native::transaction::Step,
    tokio::sync::oneshot::Sender<DbResult<simpledb_storage::engine::native::transaction::Status>>,
);
pub struct Cluster {
    pub baseline: Baseline,
    pub optimizations: Optimizations,
    initial_leaders: std::collections::BTreeMap<u64, u64>,
    pub spec: Arc<ClusterSpec>,
    pub member: simpledb_common::native::Node,
    topology: membership::Topology,
    pub net: Network,
    _meta_pool: Option<Pool>,
    meta: Arc<MetaMachine>,
    volume: Arc<Volume>,
    data: Arc<data::Data>,
    backup: backup::Backup,
    dispatch: rpc::Dispatch,
    clock: clock::Sequencer,
    meta_lease: clock::MetaLeaseController,
    complete_batchers: parking_lot::Mutex<
        std::collections::BTreeMap<
            u64,
            tokio::sync::mpsc::UnboundedSender<
                simpledb_storage::engine::native::transaction::Step,
            >,
        >,
    >,
    resolve_batchers: parking_lot::Mutex<
        std::collections::BTreeMap<u64, tokio::sync::mpsc::UnboundedSender<ResolveBatchItem>>,
    >,
    decide_batchers: parking_lot::Mutex<
        std::collections::BTreeMap<u64, tokio::sync::mpsc::UnboundedSender<ResolveBatchItem>>,
    >,
    sql_ready: std::sync::atomic::AtomicBool,
    stopping: std::sync::atomic::AtomicBool,
    pod: Option<simpledb_catalog::native::membership::Pod>,
    otel: parking_lot::RwLock<crate::otel::OtelTracer>,
    lock_service: Arc<locks::LeaderLockService>,
    lock_config: locks::DistributedLockConfig,
}
pub struct Running {
    pub cluster: Arc<Cluster>,
    end: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

pub fn network(
    spec: &ClusterSpec,
    node: u64,
    key: &[u8],
    tls: Option<&TlsConfig>,
) -> DbResult<Network> {
    crate::tls::ensure_crypto_provider();
    let client = match tls {
        Some(c) if c.client_ca_path.is_some() => Some(ClientTlsConfig {
            ca_cert_path: c.client_ca_path.clone(),
            client_cert_path: Some(c.cert_path.clone()),
            client_key_path: Some(c.key_path.clone()),
        }),
        Some(_) => return Err(crate::sem_err("peer TLS requires a client CA")),
        None => None,
    };
    let net = Network::with_client_factory(spec, node, key, move |pin| {
        let mut builder = reqwest::Client::builder();
        if client.is_none() {
            // Loopback internal servers use HyperAutoBuilder supporting h2c; prior knowledge
            // avoids HTTP/1.1 head-of-line queuing and multiplexes Raft + OLTP RPCs over HTTP/2.
            builder = builder.http2_prior_knowledge();
        }
        crate::tls::apply_client_tls_pinned(builder, client.as_ref(), pin)
    })?;
    add_contacts(&net, &spec.nodes, tls.is_some())?;
    Ok(net)
}

/// Contacts supply addresses for discovery, never voting rights or membership.
pub fn add_contacts(
    net: &Network,
    nodes: &[simpledb_common::native::Node],
    tls: bool,
) -> DbResult<()> {
    for n in nodes {
        n.validate()?;
        let address = reqwest::Url::parse(&n.internal).map_err(crate::sem_err)?;
        if (address.scheme() == "https") != tls
            || (!tls
                && !address
                    .host_str()
                    .is_some_and(|s| matches!(s, "127.0.0.1" | "[::1]" | "localhost")))
        {
            return Err(crate::sem_err(
                "internal endpoints require mutual TLS outside loopback",
            ));
        }
        net.set_node(n.clone());
    }
    Ok(())
}

impl Cluster {
    pub fn set_otel_tracer(&self, tracer: crate::otel::OtelTracer) {
        *self.otel.write() = tracer;
    }
    /// Coalesce background 2PC `Step::Complete` bookkeeping steps per primary group into
    /// a single `Action::Wave` Raft entry (up to 64 items or 10ms linger), eliminating >90%
    /// of background `Complete` Raft proposals while keeping 2PC completion latency tight.
    pub fn enqueue_complete_step(
        self: &Arc<Self>,
        primary: u64,
        step: simpledb_storage::engine::native::transaction::Step,
    ) {
        if self.is_stopping() {
            return;
        }
        let tx = {
            let mut map = self.complete_batchers.lock();
            if let Some(existing) = map.get(&primary)
                && !existing.is_closed()
            {
                existing.clone()
            } else {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
                map.insert(primary, tx.clone());
                let cluster = Arc::downgrade(self);
                tokio::spawn(async move {
                    let mut batch = Vec::with_capacity(64);
                    loop {
                        let Some(first) = rx.recv().await else {
                            break;
                        };
                        batch.clear();
                        batch.push(first);
                        let deadline = tokio::time::Instant::now() + Duration::from_millis(10);
                        while batch.len() < 64 {
                            match rx.try_recv() {
                                Ok(next) => batch.push(next),
                                Err(_) => {
                                    match tokio::time::timeout_at(deadline, rx.recv()).await {
                                        Ok(Some(next)) => batch.push(next),
                                        _ => break,
                                    }
                                }
                            }
                        }
                        let Some(c) = cluster.upgrade() else {
                            break;
                        };
                        if c.is_stopping() {
                            break;
                        }
                        let action = if batch.len() == 1 {
                            simpledb_storage::engine::native::Action::Transaction(Box::new(
                                batch.pop().unwrap(),
                            ))
                        } else {
                            simpledb_storage::engine::native::Action::Wave(std::mem::take(
                                &mut batch,
                            ))
                        };
                        let _ = tokio::time::timeout(
                            Duration::from_secs(10),
                            c.write_group(primary, action),
                        )
                        .await;
                    }
                });
                tx
            }
        };
        let _ = tx.send(step);
    }
    /// Coalesce background secondary `Step::Resolve` steps per target shard into a single
    /// `Action::Wave` RPC + Raft entry (up to `BG_STEP_BATCH_MAX` = 64 items or
    /// `BG_STEP_BATCH_LINGER` = 4ms linger), slashing background Raft index & RPC churn on
    /// `BatchInsert50` and `CrossShard_2PC` without delaying readers.
    pub async fn resolve_step_batched(
        self: &Arc<Self>,
        group: u64,
        step: simpledb_storage::engine::native::transaction::Step,
    ) -> DbResult<simpledb_storage::engine::native::transaction::Status> {
        self.batch_bg_tx_step(&self.resolve_batchers, group, step).await
    }
    /// Coalesce background Async-1RTT primary `Step::Decide` steps per primary group into a
    /// single `Action::Wave` RPC + Raft entry in Balanced mode (up to `BG_STEP_BATCH_MAX` = 64
    /// items or `BG_STEP_BATCH_LINGER` = 4ms linger).
    pub async fn decide_step_batched(
        self: &Arc<Self>,
        group: u64,
        step: simpledb_storage::engine::native::transaction::Step,
    ) -> DbResult<simpledb_storage::engine::native::transaction::Status> {
        if self.spec.dr.mode != simpledb_common::native::Mode::Balanced {
            return self.transaction_step(group, step).await;
        }
        self.batch_bg_tx_step(&self.decide_batchers, group, step).await
    }
    async fn batch_bg_tx_step(
        self: &Arc<Self>,
        batchers: &parking_lot::Mutex<
            std::collections::BTreeMap<u64, tokio::sync::mpsc::UnboundedSender<ResolveBatchItem>>,
        >,
        group: u64,
        step: simpledb_storage::engine::native::transaction::Step,
    ) -> DbResult<simpledb_storage::engine::native::transaction::Status> {
        if self.is_stopping() {
            return Err(crate::busy_err("cluster stopping"));
        }
        let tx = {
            let mut map = batchers.lock();
            if let Some(existing) = map.get(&group)
                && !existing.is_closed()
            {
                existing.clone()
            } else {
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<ResolveBatchItem>();
                map.insert(group, tx.clone());
                let cluster = Arc::downgrade(self);
                tokio::spawn(async move {
                    let mut steps = Vec::with_capacity(BG_STEP_BATCH_MAX);
                    let mut waiters = Vec::with_capacity(BG_STEP_BATCH_MAX);
                    loop {
                        let Some((first_step, first_tx)) = rx.recv().await else {
                            break;
                        };
                        steps.clear();
                        waiters.clear();
                        steps.push(first_step);
                        waiters.push(first_tx);
                        let deadline = tokio::time::Instant::now() + BG_STEP_BATCH_LINGER;
                        while steps.len() < BG_STEP_BATCH_MAX {
                            match rx.try_recv() {
                                Ok((s, w)) => {
                                    steps.push(s);
                                    waiters.push(w);
                                }
                                Err(_) => {
                                    match tokio::time::timeout_at(deadline, rx.recv()).await {
                                        Ok(Some((s, w))) => {
                                            steps.push(s);
                                            waiters.push(w);
                                        }
                                        _ => break,
                                    }
                                }
                            }
                        }
                        let Some(c) = cluster.upgrade() else {
                            for w in waiters.drain(..) {
                                let _ = w.send(Err(crate::busy_err("cluster stopping")));
                            }
                            break;
                        };
                        if c.is_stopping() {
                            for w in waiters.drain(..) {
                                let _ = w.send(Err(crate::busy_err("cluster stopping")));
                            }
                            break;
                        }
                        let n = steps.len();
                        let action = if n == 1 {
                            simpledb_storage::engine::native::Action::Transaction(Box::new(
                                steps.pop().unwrap(),
                            ))
                        } else {
                            simpledb_storage::engine::native::Action::Wave(std::mem::take(
                                &mut steps,
                            ))
                        };
                        let res = tokio::time::timeout(
                            Duration::from_secs(10),
                            c.write_group(group, action),
                        )
                        .await;
                        match res {
                            Ok(Ok(simpledb_storage::engine::native::ResultData::Transaction(st)))
                                if n == 1 =>
                            {
                                if let Some(w) = waiters.pop() {
                                    let _ = w.send(Ok(*st));
                                }
                            }
                            Ok(Ok(simpledb_storage::engine::native::ResultData::Wave(results)))
                                if results.len() == waiters.len() =>
                            {
                                for (w, r) in waiters.drain(..).zip(results) {
                                    let _ = w.send(r);
                                }
                            }
                            Ok(Ok(_)) => {
                                for w in waiters.drain(..) {
                                    let _ = w.send(Err(DbError::WriterFenced));
                                }
                            }
                            Ok(Err(e)) => {
                                for w in waiters.drain(..) {
                                    let _ = w.send(Err(e.clone()));
                                }
                            }
                            Err(_) => {
                                for w in waiters.drain(..) {
                                    let _ = w.send(Err(crate::busy_err("resolve batch timeout")));
                                }
                            }
                        }
                    }
                });
                tx
            }
        };
        let (reply_tx, reply_rx) = tokio::sync::oneshot::channel();
        tx.send((step, reply_tx))
            .map_err(|_| crate::busy_err("resolve batcher closed"))?;
        reply_rx
            .await
            .map_err(|_| crate::busy_err("resolve batcher dropped"))?
    }
    pub fn otel_tracer(&self) -> crate::otel::OtelTracer {
        self.otel.read().clone()
    }
    #[inline]
    pub fn otel_enabled(&self) -> bool {
        self.otel.read().is_enabled()
    }
    pub fn lock_service(&self) -> Arc<locks::LeaderLockService> {
        self.lock_service.clone()
    }
    pub fn lock_config(&self) -> &locks::DistributedLockConfig {
        &self.lock_config
    }
    async fn reap_locks_worker(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut interval = crate::skip_interval(self.lock_config.reaper_interval());
        loop {
            tokio::select! {
                _ = crate::tls::wait_shutdown(&mut stop) => break,
                _ = interval.tick() => {
                    let _ = self.lock_service.reap_all_expired();
                }
            }
        }
    }
    async fn open(
        opts: &Options,
        net: Network,
        store: simpledb_storage::ObjectStoreClient,
        member: simpledb_common::native::Node,
        known: Option<simpledb_catalog::native::Directory>,
        joining: bool,
    ) -> DbResult<Arc<Self>> {
        let spec = opts.spec.clone();
        let baseline = Baseline::from_env()?;
        let optimizations = match std::env::var("SIMPLEDB_NATIVE_OPTIMIZATIONS") {
            Ok(v) => Optimizations::parse(&v)?,
            Err(_) => Optimizations::recommended(),
        };
        optimizations.warn_if_experimental();
        if optimizations.read_reply {
            net.enable_read_replies();
        }
        let pod = membership::pod_identity()?;
        let volume = Volume::open_as(
            &spec,
            &member,
            &opts.dir,
            opts.bootstrap || joining,
            pod.map(|p| p.pvc),
        )?;
        if let Some(d) = &known {
            membership::install(&net, d)?;
            if joining {
                volume.remember(d)?;
            }
        }
        let backup = backup::Backup::new(spec.clone(), store.clone());
        let meta = Arc::new(MetaMachine::new(spec.clone()));
        let pool = member
            .meta
            .then(|| Pool::open(&volume.path.join("meta"), &net, true, 2))
            .transpose()?;
        let data = Arc::new(data::Data::open(store, Some(volume.path.join("sst_cache"))).await?);
        let clock = clock::Sequencer::new();
        let volume = Arc::new(volume);
        volume.track_async(clock.instance()).await?;
        let cluster = Arc::new(Self {
            member,
            initial_leaders: membership::initial_leaders(&spec),
            topology: membership::Topology::new(known),
            baseline,
            optimizations,
            backup,
            data,
            net,
            spec,
            meta,
            _meta_pool: pool,
            volume,
            dispatch: rpc::Dispatch::new(),
            clock,
            meta_lease: clock::MetaLeaseController::new(),
            complete_batchers: Default::default(),
            resolve_batchers: Default::default(),
            decide_batchers: Default::default(),
            sql_ready: Default::default(),
            stopping: Default::default(),
            pod,
            otel: parking_lot::RwLock::new(crate::otel::OtelTracer::disabled("simpledb-native")),
            lock_service: locks::LeaderLockService::new(),
            lock_config: locks::DistributedLockConfig::from_env(),
        });
        // A bound volume can lose just its M journal. Keep the remaining
        // D voters online and route Meta requests remotely. Reconciliation
        // reports the missing log and will never recreate the original vote.
        // Explicit bootstrap always fails closed on a missing bound log.
        let lost_meta = !opts.bootstrap
            && !joining
            && cluster.volume.exists(META)
            && cluster.topology.load().is_some()
            && cluster
                ._meta_pool
                .as_ref()
                .ok_or(DbError::WriterFenced)?
                .journal()
                .binding(META)?
                .is_none();
        if lost_meta {
            tracing::warn!("missing bound Meta log, waiting for authorized replacement");
        } else {
            cluster.boot_meta().await?;
        }
        Ok(cluster)
    }

    async fn initialize_meta(&self) -> DbResult<()> {
        let Some(peer) = self.net.peer(META) else {
            return Ok(());
        };
        if !peer.status().is_leader() {
            return Ok(());
        }
        if matches!(self.meta.query(&MetaQuery::Directory)?, MetaReply::Pending) {
            let init = MetaCommand::Bootstrap {
                lineage: uuid::Uuid::new_v4(),
                id: self.spec.bootstrap_id,
                digest: self.spec.digest(),
            };
            self.write_meta(init).await?;
        }
        Ok(())
    }

    async fn maintain(self: Arc<Self>, mut stop: watch::Receiver<bool>) {
        let mut interval = crate::skip_interval(Duration::from_millis(250));
        loop {
            tokio::select! {
                _=crate::tls::wait_shutdown(&mut stop)=>break,
                _=interval.tick()=>{
                    if let Err(e)=self.initialize_meta().await{tracing::debug!(%e,"metadata initialization pending");}
                }
            }
        }
    }
}
pub async fn start(opts: Options) -> DbResult<Running> {
    let cfg = simpledb_common::config::ObjectStoreConfig::from_uri(&opts.spec.dr.root)
        .map_err(crate::sem_err)?;
    start_with_store(opts, simpledb_storage::ObjectStoreClient::new(&cfg)?).await
}
pub async fn start_with_store(
    opts: Options,
    store: simpledb_storage::ObjectStoreClient,
) -> DbResult<Running> {
    start_member(opts, store, None).await
}
pub async fn join(opts: Options, contacts: &[simpledb_common::native::Node]) -> DbResult<Running> {
    if opts.bootstrap {
        return Err(crate::sem_err("joining and bootstrap are exclusive"));
    }
    let cfg = simpledb_common::config::ObjectStoreConfig::from_uri(&opts.spec.dr.root)
        .map_err(crate::sem_err)?;
    join_with_store(
        opts,
        simpledb_storage::ObjectStoreClient::new(&cfg)?,
        contacts,
    )
    .await
}
pub async fn join_with_store(
    opts: Options,
    store: simpledb_storage::ObjectStoreClient,
    contacts: &[simpledb_common::native::Node],
) -> DbResult<Running> {
    if opts.bootstrap {
        return Err(crate::sem_err("joining and bootstrap are exclusive"));
    }
    start_member(opts, store, Some(contacts)).await
}
async fn start_member(
    opts: Options,
    store: simpledb_storage::ObjectStoreClient,
    contacts: Option<&[simpledb_common::native::Node]>,
) -> DbResult<Running> {
    let net = network(&opts.spec, opts.node, &opts.key, opts.tls.as_ref())?;
    let joining = contacts.is_some();
    let known = if let Some(addresses) = contacts {
        add_contacts(&net, addresses, opts.tls.is_some())?;
        Some(membership::join_directory(&opts.spec, &net).await?)
    } else {
        Volume::cached(&opts.spec, &opts.dir)?
    };
    let n = match &known {
        Some(d) => d.nodes.get(&opts.node).ok_or(DbError::WriterFenced)?,
        None => opts.spec.node(opts.node)?,
    }
    .clone();
    let acceptor = opts
        .tls
        .as_ref()
        .map(crate::tls::build_tls_acceptor)
        .transpose()?;
    let addr = opts
        .internal_bind
        .map(|a| a.to_string())
        .unwrap_or_else(|| n.internal.split_once("://").unwrap().1.to_owned());
    let listener = TcpListener::bind(addr).await.map_err(crate::sto_err)?;
    let cluster = Cluster::open(&opts, net, store, n, known, joining).await?;
    let (end, stop) = watch::channel(false);
    let tasks = vec![
        tokio::spawn(crate::tls::serve_axum_with_optional_tls(
            listener,
            cluster.router(),
            acceptor,
            stop.clone(),
        )),
        tokio::spawn(cluster.clone().watch_directory(stop.clone())),
        tokio::spawn(cluster.clone().schedule(stop.clone())),
        tokio::spawn(cluster.clone().watch_health(stop.clone())),
        tokio::spawn(cluster.clone().serve_streams(stop.clone())),
        tokio::spawn(cluster.clone().backup_worker(stop.clone())),
        tokio::spawn(cluster.clone().sequence(stop.clone())),
        tokio::spawn(cluster.clone().batch_remote_tso(stop.clone())),
        tokio::spawn(cluster.clone().guard_readers(stop.clone())),
        tokio::spawn(cluster.clone().resume_changes(stop.clone())),
        tokio::spawn(cluster.clone().resolve_transactions(stop.clone())),
        tokio::spawn(cluster.clone().archive_worker(stop.clone())),
        tokio::spawn(cluster.clone().checkpoint_worker(stop.clone())),
        tokio::spawn(cluster.clone().reap_locks_worker(stop.clone())),
        tokio::spawn(cluster.clone().maintain_meta_lease(stop.clone())),
        tokio::spawn(cluster.clone().maintain(stop)),
    ];
    Ok(Running {
        cluster,
        end,
        tasks,
    })
}
impl Running {
    /// A failed worker is a local fault. A slow or unavailable remote
    /// dependency keeps the worker running and must not trip liveness.
    pub async fn critical_worker_exit(&self) {
        while !self.tasks.iter().any(JoinHandle::is_finished) {
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        self.cluster
            .stopping
            .store(true, std::sync::atomic::Ordering::Release);
    }
    pub fn subscribe_shutdown(&self) -> watch::Receiver<bool> {
        self.end.subscribe()
    }
    pub async fn shutdown(mut self) {
        let _ = self.end.send(true);
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
        for peer in self.cluster.net.peers() {
            peer.shutdown().await;
        }
    }
}
impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.end.send(true);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bg_step_batch_constants_match_documented_limits() {
        assert_eq!(BG_STEP_BATCH_MAX, 64);
        assert_eq!(BG_STEP_BATCH_LINGER, Duration::from_millis(4));
    }
}
