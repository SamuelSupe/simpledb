//! Fused native cluster. Bootstrap and normal restart are separate operations.
mod optimizations;
pub use optimizations::Optimizations;
mod backup;
mod clock;
mod compute;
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
    Isolation, RecoveryPlan, RestoreReport, inspect_archive, restore_native, retire_native,
};
mod strict;
pub use clock::{ClockStats, CommitGuard, Demand, Snapshot};
pub use replay::{Rebuild, VerifiedBase, replay_archive, verify_baseline};
mod rpc;
pub use data::{DataRead, DataReply};
mod volume;
pub use rpc::{Info, RpcMetricsSnapshot, inspect};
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
    complete_slots: Arc<tokio::sync::Semaphore>,
    sql_ready: std::sync::atomic::AtomicBool,
    stopping: std::sync::atomic::AtomicBool,
    pod: Option<simpledb_catalog::native::membership::Pod>,
    otel: parking_lot::RwLock<crate::otel::OtelTracer>,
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
        crate::tls::apply_client_tls_pinned(reqwest::Client::builder(), client.as_ref(), pin)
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
    pub fn otel_tracer(&self) -> crate::otel::OtelTracer {
        self.otel.read().clone()
    }
    #[inline]
    pub fn otel_enabled(&self) -> bool {
        self.otel.read().is_enabled()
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
            complete_slots: Arc::new(tokio::sync::Semaphore::new(256)),
            sql_ready: Default::default(),
            stopping: Default::default(),
            pod,
            otel: parking_lot::RwLock::new(crate::otel::OtelTracer::disabled("simpledb-native")),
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
    start_member(
        opts,
        simpledb_storage::ObjectStoreClient::new(&cfg)?,
        Some(contacts),
    )
    .await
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
