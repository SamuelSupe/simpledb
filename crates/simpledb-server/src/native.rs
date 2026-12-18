//! Fused native cluster. Bootstrap and normal restart are separate operations.
mod backup;
mod clock;
mod compute;
mod cut;
mod data;
mod ddl;
mod replay;
mod restore;
pub use restore::{
    Isolation, RecoveryPlan, RestoreReport, inspect_archive, restore_native, retire_native,
};
mod strict;
pub use clock::{ClockStats, Demand, Snapshot};
pub use replay::{Rebuild, VerifiedBase, replay_archive, verify_baseline};
mod rpc;
pub use data::{DataRead, DataReply};
mod volume;
pub use rpc::{Info, inspect};
use simpledb_catalog::native::{MetaCommand, MetaMachine, MetaQuery, MetaReply};
use simpledb_common::{
    DbError, DbResult,
    config::{ClientTlsConfig, TlsConfig},
    native::{ClusterSpec, META},
};
use simpledb_consensus::{Pool, Replica, Settings, transport::Network};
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
    pub spec: Arc<ClusterSpec>,
    pub net: Network,
    _meta_pool: Option<Pool>,
    meta: Arc<MetaMachine>,
    volume: Volume,
    data: Arc<data::Data>,
    backup: backup::Backup,
    dispatch: rpc::Dispatch,
    clock: clock::Sequencer,
    sql_ready: std::sync::atomic::AtomicBool,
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
    for n in &spec.nodes {
        let address = reqwest::Url::parse(&n.internal).map_err(crate::sem_err)?;
        if (address.scheme() == "https") != client.is_some()
            || (client.is_none()
                && !address
                    .host_str()
                    .is_some_and(|s| matches!(s, "127.0.0.1" | "[::1]" | "localhost")))
        {
            return Err(crate::sem_err(
                "internal endpoints require mutual TLS outside loopback",
            ));
        }
    }
    let builder = crate::tls::apply_client_tls(reqwest::Client::builder(), client.as_ref())?;
    Network::with_client(spec, node, key, builder)
}

impl Cluster {
    async fn open(
        opts: &Options,
        net: Network,
        store: simpledb_storage::ObjectStoreClient,
    ) -> DbResult<Arc<Self>> {
        let spec = opts.spec.clone();
        let baseline = Baseline::from_env()?;
        let volume = Volume::open(&spec, opts.node, &opts.dir, opts.bootstrap)?;
        let backup = backup::Backup::new(spec.clone(), store.clone());
        let meta = Arc::new(MetaMachine::new(spec.clone()));
        let group = spec.groups().next().unwrap();
        let pool = if group.voters.contains(&opts.node) {
            let lane = Pool::open(&volume.path.join("meta"), &net, true, 2)?;
            let replica = Replica {
                group: group.clone(),
                identity: spec.identity,
                peer: opts.node,
                learner: false,
            };
            if !volume.exists(META) {
                restore::seed_replica(&backup.repo, &lane, &replica, meta.as_ref()).await?;
            }
            let peer = lane
                .start(
                    replica,
                    !volume.exists(META),
                    meta.clone(),
                    baseline.settings(),
                )
                .await?;
            volume.bind(META)?;
            net.attach(&group, peer)?;
            Some(lane)
        } else {
            None
        };
        let data = Arc::new(data::Data::new(store)?);
        Ok(Arc::new(Self {
            baseline,
            backup,
            data,
            net,
            spec,
            meta,
            _meta_pool: pool,
            volume,
            dispatch: rpc::Dispatch::new(),
            clock: clock::Sequencer::new(),
            sql_ready: Default::default(),
        }))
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
    let n = opts.spec.node(opts.node)?;
    let net = network(&opts.spec, opts.node, &opts.key, opts.tls.as_ref())?;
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
    let cluster = Cluster::open(&opts, net, store).await?;
    let (end, stop) = watch::channel(false);
    let tasks = vec![
        tokio::spawn(crate::tls::serve_axum_with_optional_tls(
            listener,
            cluster.router(),
            acceptor,
            stop.clone(),
        )),
        tokio::spawn(cluster.clone().serve_streams(stop.clone())),
        tokio::spawn(cluster.clone().backup_worker(stop.clone())),
        tokio::spawn(cluster.clone().sequence(stop.clone())),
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
