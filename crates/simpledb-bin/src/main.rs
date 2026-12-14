use anyhow::{Result, bail};
use clap::{Args, Parser, Subcommand, ValueEnum};
use simpledb_common::config::{
    AuditSinkConfig, AuthConfig, ClientTlsConfig, CoordinatorConfig, DiagnosticsConfig,
    DistributedConfig, EtcdConfig, EtcdCoordMode, HaConfig, NodeFileConfig, ObjectStoreConfig,
    OtelConfig, StorageConfig, TlsConfig, TsoMode, TxnConfig,
};
use simpledb_common::{Datum, Durability, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{
    ServerOptions, start_primary_node, start_primary_node_with_options,
    start_replica_node_with_options,
};
use simpledb_sql::QueryRequestOpts;
use simpledb_storage::{PitrTarget, bootstrap_etcd_from_object_store, restore_pitr_with_coord};
use std::net::SocketAddr;
use std::time::Instant;
use tracing_subscriber::EnvFilter;
#[derive(Parser, Debug)]
#[command(
    name = "simpledb",
    about = "Cloud-native Rust OLTP database over HTTP + Apache OpenDAL Object Storage"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum CoordBackendArg {
    ObjectStore,
    Etcd,
}
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
enum EtcdModeArg {
    Full,
    LeaseOnly,
}
#[derive(Args, Debug, Clone)]
struct CoordArgs {
    #[arg(long, env = "SIMPLEDB_COORD_BACKEND", value_enum)]
    coord_backend: Option<CoordBackendArg>,
    #[arg(long, env = "SIMPLEDB_ETCD_ENDPOINTS", value_delimiter = ',')]
    etcd_endpoints: Vec<String>,
    #[arg(long, env = "SIMPLEDB_ETCD_PREFIX")]
    etcd_prefix: Option<String>,
    #[arg(long, env = "SIMPLEDB_ETCD_MODE", value_enum)]
    etcd_mode: Option<EtcdModeArg>,
    #[arg(long, env = "SIMPLEDB_ETCD_USERNAME")]
    etcd_username: Option<String>,
    #[arg(long, env = "SIMPLEDB_ETCD_PASSWORD")]
    etcd_password: Option<String>,
    #[arg(long)]
    etcd_ca_cert: Option<String>,
    #[arg(long)]
    etcd_client_cert: Option<String>,
    #[arg(long)]
    etcd_client_key: Option<String>,
}
impl CoordArgs {
    fn has_etcd_overrides(&self) -> bool {
        !self.etcd_endpoints.is_empty()
            || self.etcd_prefix.is_some()
            || self.etcd_mode.is_some()
            || self.etcd_username.is_some()
            || self.etcd_password.is_some()
            || self.etcd_ca_cert.is_some()
            || self.etcd_client_cert.is_some()
            || self.etcd_client_key.is_some()
    }
    fn merge_etcd(&self, cell_id: &str, base: Option<EtcdConfig>) -> EtcdConfig {
        let mut cfg = base.unwrap_or_else(|| EtcdConfig {
            endpoints: vec!["http://127.0.0.1:2379".into()],
            prefix: "/simpledb".into(),
            cell_id: cell_id.into(),
            mode: EtcdCoordMode::Full,
            ..EtcdConfig::default()
        });
        if !self.etcd_endpoints.is_empty() {
            cfg.endpoints = self.etcd_endpoints.clone();
        }
        if let Some(ref p) = self.etcd_prefix {
            cfg.prefix = p.clone();
        }
        if let Some(m) = self.etcd_mode {
            cfg.mode = match m {
                EtcdModeArg::Full => EtcdCoordMode::Full,
                EtcdModeArg::LeaseOnly => EtcdCoordMode::LeaseOnly,
            };
        }
        if let Some(ref u) = self.etcd_username {
            cfg.username = Some(u.clone());
        }
        if let Some(ref p) = self.etcd_password {
            cfg.password = Some(p.clone());
        }
        if self.etcd_ca_cert.is_some()
            || self.etcd_client_cert.is_some()
            || self.etcd_client_key.is_some()
        {
            let mut t = cfg.tls.unwrap_or(ClientTlsConfig {
                ca_cert_path: None,
                client_cert_path: None,
                client_key_path: None,
            });
            if let Some(ref v) = self.etcd_ca_cert {
                t.ca_cert_path = Some(v.clone());
            }
            if let Some(ref v) = self.etcd_client_cert {
                t.client_cert_path = Some(v.clone());
            }
            if let Some(ref v) = self.etcd_client_key {
                t.client_key_path = Some(v.clone());
            }
            cfg.tls = Some(t);
        }
        cfg
    }
    fn to_etcd_config(&self, cell_id: &str) -> Result<EtcdConfig> {
        Ok(self.merge_etcd(cell_id, None))
    }
    fn to_coordinator(&self, cell_id: &str) -> Result<CoordinatorConfig> {
        match self.coord_backend.unwrap_or(CoordBackendArg::ObjectStore) {
            CoordBackendArg::ObjectStore => Ok(CoordinatorConfig::ObjectStore),
            CoordBackendArg::Etcd => Ok(CoordinatorConfig::Etcd(self.to_etcd_config(cell_id)?)),
        }
    }
    // BUG-88: merge CLI/env etcd flags onto file config without clobbering file etcd fields or dropping overrides.
    fn merge_into(&self, cell_id: &str, base: CoordinatorConfig) -> CoordinatorConfig {
        match (self.coord_backend, base) {
            (Some(CoordBackendArg::ObjectStore), _) => CoordinatorConfig::ObjectStore,
            (Some(CoordBackendArg::Etcd), CoordinatorConfig::Etcd(ec)) => {
                CoordinatorConfig::Etcd(self.merge_etcd(cell_id, Some(ec)))
            }
            (Some(CoordBackendArg::Etcd), _) => {
                CoordinatorConfig::Etcd(self.merge_etcd(cell_id, None))
            }
            (None, CoordinatorConfig::Etcd(ec)) => {
                if self.has_etcd_overrides() {
                    CoordinatorConfig::Etcd(self.merge_etcd(cell_id, Some(ec)))
                } else {
                    CoordinatorConfig::Etcd(ec)
                }
            }
            (None, other) => other,
        }
    }
}
#[derive(Args, Debug, Clone)]
struct ServerTlsArgs {
    #[arg(long)]
    tls_cert: Option<String>,
    #[arg(long)]
    tls_key: Option<String>,
    #[arg(long)]
    tls_client_ca: Option<String>,
}
impl ServerTlsArgs {
    fn to_config(&self) -> Result<Option<TlsConfig>> {
        self.merge_into(None)
    }
    // BUG-88: preserve --tls-client-ca when merging onto file.tls and never silently drop it.
    fn merge_into(&self, base: Option<TlsConfig>) -> Result<Option<TlsConfig>> {
        match (base, &self.tls_cert, &self.tls_key) {
            (Some(mut cfg), c, k) => {
                if c.is_some() != k.is_some() {
                    bail!("both --tls-cert and --tls-key must be provided together");
                }
                if let (Some(c), Some(k)) = (c, k) {
                    cfg.cert_path = c.clone();
                    cfg.key_path = k.clone();
                }
                if let Some(ref ca) = self.tls_client_ca {
                    cfg.client_ca_path = Some(ca.clone());
                }
                Ok(Some(cfg))
            }
            (None, Some(c), Some(k)) => Ok(Some(TlsConfig {
                cert_path: c.clone(),
                key_path: k.clone(),
                client_ca_path: self.tls_client_ca.clone(),
            })),
            (None, None, None) => {
                if self.tls_client_ca.is_some() {
                    bail!("--tls-client-ca requires TLS cert/key (via flags or config file)");
                }
                Ok(None)
            }
            _ => bail!("both --tls-cert and --tls-key must be provided together"),
        }
    }
}
#[derive(Args, Debug, Clone)]
struct ClientTlsArgs {
    #[arg(long)]
    tls_ca: Option<String>,
    #[arg(long)]
    tls_client_cert: Option<String>,
    #[arg(long)]
    tls_client_key: Option<String>,
}
impl ClientTlsArgs {
    fn to_config(&self) -> Option<ClientTlsConfig> {
        (self.tls_ca.is_some() || self.tls_client_cert.is_some() || self.tls_client_key.is_some())
            .then(|| ClientTlsConfig {
                ca_cert_path: self.tls_ca.clone(),
                client_cert_path: self.tls_client_cert.clone(),
                client_key_path: self.tls_client_key.clone(),
            })
    }
}
#[derive(Args, Debug, Clone)]
struct HaArgs {
    #[arg(long, default_value_t = false)]
    ha_enabled: bool,
    #[arg(long, env = "SIMPLEDB_NODE_ID")]
    node_id: Option<String>,
    #[arg(long, env = "SIMPLEDB_ADVERTISE_URL")]
    advertise_url: Option<String>,
    #[arg(long)]
    lease_ttl_ms: Option<u64>,
    #[arg(long, default_value_t = false)]
    auto_promote: bool,
    #[arg(long, env = "SIMPLEDB_ROUTER_URL")]
    router_url: Option<String>,
    #[arg(long, env = "SIMPLEDB_ROUTER_ADMIN_TOKEN")]
    router_admin_token: Option<String>,
}
impl HaArgs {
    fn merge_into(&self, base: Option<HaConfig>) -> Option<HaConfig> {
        let mut cfg = match (base, self.ha_enabled || self.auto_promote) {
            (Some(b), _) => b,
            (None, true) => HaConfig {
                enabled: true,
                ..HaConfig::default()
            },
            (None, false) => return None,
        };
        if self.ha_enabled {
            cfg.enabled = true;
        }
        if self.auto_promote {
            cfg.enabled = true;
            cfg.auto_promote = true;
        }
        if let Some(ref id) = self.node_id {
            cfg.node_id = id.clone();
        }
        if let Some(ref adv) = self.advertise_url {
            cfg.advertise_url = Some(adv.clone());
        }
        if let Some(ttl) = self.lease_ttl_ms {
            cfg.lease_ttl_ms = ttl;
        }
        if let Some(ref rurl) = self.router_url {
            cfg.router_url = Some(rurl.clone());
        }
        if let Some(ref rtok) = self.router_admin_token {
            cfg.router_admin_token = Some(rtok.clone());
        }
        Some(cfg)
    }
}
#[derive(Args, Debug, Clone)]
struct ObsArgs {
    #[arg(long)]
    audit_storage: Option<String>,
    #[arg(long)]
    audit_webhook: Option<String>,
    #[arg(long, env = "SIMPLEDB_AUDIT_WEBHOOK_SECRET")]
    audit_webhook_secret: Option<String>,
    #[arg(long)]
    otlp_logs_endpoint: Option<String>,
    #[arg(long)]
    otlp_traces_endpoint: Option<String>,
}
impl ObsArgs {
    // BUG-88: merge CLI/env audit flags onto file.audit_sink so webhook_secret / object_store are never silently dropped.
    fn merge_audit_sink(&self, base: Option<AuditSinkConfig>) -> Result<Option<AuditSinkConfig>> {
        let mut cfg = base.unwrap_or_default();
        if let Some(u) = self.audit_storage.as_deref() {
            cfg.object_store =
                Some(ObjectStoreConfig::from_uri(u).map_err(|e| anyhow::anyhow!(e))?);
        }
        if let Some(ref url) = self.audit_webhook {
            cfg.webhook_url = Some(url.clone());
        }
        if let Some(ref sec) = self.audit_webhook_secret {
            cfg.webhook_secret = Some(sec.clone());
        }
        if let Some(ref ep) = self.otlp_logs_endpoint {
            cfg.otlp_logs_endpoint = Some(ep.clone());
        }
        Ok(cfg.is_enabled().then_some(cfg))
    }
    fn to_otel(&self, svc: &str) -> Option<OtelConfig> {
        self.otlp_traces_endpoint.as_ref().map(|ep| OtelConfig {
            otlp_traces_endpoint: Some(ep.clone()),
            service_name: svc.into(),
            ..OtelConfig::default()
        })
    }
}
#[derive(Args, Debug, Clone)]
struct NodeCommon {
    #[arg(long)]
    config: Option<String>,
    #[arg(long, env = "SIMPLEDB_STORAGE")]
    storage: Option<String>,
    #[arg(long, env = "SIMPLEDB_CELL_ID")]
    cell_id: Option<String>,
    #[arg(long)]
    cache_dir: Option<String>,
    #[arg(long, default_value_t = false)]
    auth_enabled: bool,
    #[arg(long)]
    slow_query_ms: Option<u64>,
    #[arg(long, env = "SIMPLEDB_COMPACTION_IO_LIMIT_BPS")]
    compaction_io_limit_bps: Option<u64>,
    #[command(flatten)]
    coord: CoordArgs,
    #[command(flatten)]
    tls: ServerTlsArgs,
    #[command(flatten)]
    ha: HaArgs,
    #[command(flatten)]
    obs: ObsArgs,
}
impl NodeCommon {
    fn resolve(
        &self,
        cli_gc_ms: Option<u64>,
        cli_tok: Option<String>,
        cli_ctls: Option<ClientTlsConfig>,
        svc: &str,
    ) -> Result<(String, StorageConfig, TxnConfig, AuthConfig, ServerOptions)> {
        let file = match &self.config {
            Some(p) => NodeFileConfig::load_from_json_file(p)?,
            None => NodeFileConfig::default(),
        };
        let cell_id = self
            .cell_id
            .clone()
            .or(file.cell_id)
            .unwrap_or_else(|| "default".into());
        let mut scfg = file.storage.unwrap_or_else(|| StorageConfig {
            object_store: ObjectStoreConfig::LocalFs {
                root: "/tmp/simpledb".into(),
            },
            ..StorageConfig::default()
        });
        if let Some(ref uri) = self.storage {
            scfg.object_store = ObjectStoreConfig::from_uri(uri).map_err(|e| anyhow::anyhow!(e))?;
        }
        if let Some(gc) = cli_gc_ms {
            scfg.group_commit_interval_ms = gc;
        }
        if let Some(ref dir) = self.cache_dir {
            scfg.local_disk_cache_dir = Some(dir.clone());
        }
        if let Some(bps) = self.compaction_io_limit_bps {
            scfg.compaction_io_limit_bytes_per_sec = bps;
        }
        scfg.coordinator = self.coord.merge_into(&cell_id, scfg.coordinator);
        let mut auth_cfg = file.auth.unwrap_or_default();
        if self.auth_enabled {
            auth_cfg.auth_enabled = true;
        }
        if let Some(tok) = cli_tok.filter(|s| !s.trim().is_empty()) {
            auth_cfg.admin_token = Some(tok);
        }
        let mut diagnostics = file.diagnostics.unwrap_or_default();
        if let Some(ms) = self.slow_query_ms {
            diagnostics.slow_query_threshold_ms = ms;
        }
        let ha = self.ha.merge_into(file.ha);
        if scfg.local_append_wal
            && (ha.as_ref().is_some_and(|h| h.enabled) || svc != "simpledb-primary")
        {
            bail!("local append WAL requires a private primary without HA");
        }
        let opts = ServerOptions {
            tls: self.tls.merge_into(file.tls)?,
            client_tls: cli_ctls.or(file.client_tls),
            diagnostics,
            ha,
            audit_sink: self.obs.merge_audit_sink(file.audit_sink)?,
            otel: self.obs.to_otel(svc).or(file.otel),
            oidc: file.oidc,
        };
        Ok((cell_id, scfg, file.txn.unwrap_or_default(), auth_cfg, opts))
    }
}
#[derive(Subcommand, Debug)]
enum Command {
    WalVoter {
        #[arg(long)]
        listen: SocketAddr,
        #[arg(long)]
        directory: std::path::PathBuf,
        #[arg(long)]
        tls_cert: String,
        #[arg(long)]
        tls_key: String,
        #[arg(long)]
        tls_client_ca: String,
    },
    Primary {
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: SocketAddr,
        #[command(flatten)]
        common: NodeCommon,
        #[arg(long)]
        group_commit_ms: Option<u64>,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
        admin_token: Option<String>,
    },
    Replica {
        #[arg(long, default_value = "127.0.0.1:8081")]
        listen: SocketAddr,
        #[command(flatten)]
        common: NodeCommon,
        #[arg(long)]
        primary_url: Option<String>,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[command(flatten)]
        upstream_tls: ClientTlsArgs,
    },
    Router {
        #[arg(long, default_value = "127.0.0.1:8000")]
        listen: SocketAddr,
        #[arg(long)]
        primary: String,
        #[arg(long, value_delimiter = ',')]
        replicas: Vec<String>,
        #[arg(long, env = "SIMPLEDB_CELL_ID", default_value = "default")]
        cell_id: String,
        #[arg(long, default_value_t = false)]
        auth_enabled: bool,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[arg(long, env = "SIMPLEDB_HA_STORAGE")]
        ha_storage: Option<String>,
        #[arg(long, env = "SIMPLEDB_TOPOLOGY_STORAGE")]
        topology_storage: Option<String>,
        #[arg(long)]
        otlp_traces_endpoint: Option<String>,
        /// Enable SimpleDB v2.0 distributed partitioned tables, native cross-shard 2PC & global SQL execution.
        #[arg(long, env = "SIMPLEDB_DISTRIBUTED", default_value_t = false)]
        distributed: bool,
        /// Enable 1-RTT Percolator Async Commit for cross-shard 2PC transactions (default true when --distributed).
        #[arg(long, env = "SIMPLEDB_ASYNC_COMMIT", default_value_t = true)]
        async_commit: bool,
        /// Optional standalone TSO server endpoint (omit to use embedded TSO leader in Router).
        #[arg(long, env = "SIMPLEDB_TSO_ENDPOINT")]
        tso_endpoint: Option<String>,
        #[command(flatten)]
        coord: CoordArgs,
        #[command(flatten)]
        tls: ServerTlsArgs,
        #[command(flatten)]
        upstream_tls: ClientTlsArgs,
    },
    /// Run a dedicated standalone Global TSO (Timestamp Oracle) server for large distributed clusters.
    Tso {
        #[arg(long, default_value = "127.0.0.1:8010")]
        listen: SocketAddr,
        #[arg(long, default_value_t = 3_000)]
        window_ms: u64,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[command(flatten)]
        coord: CoordArgs,
    },
    Standalone {
        #[arg(long, default_value = "127.0.0.1:8000")]
        listen: SocketAddr,
        #[arg(long, default_value = "file:///tmp/simpledb")]
        storage: String,
        #[arg(long, default_value_t = 2)]
        replicas: usize,
        #[arg(long, default_value_t = 5)]
        group_commit_ms: u64,
        #[arg(long, default_value_t = false)]
        auth_enabled: bool,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
        admin_token: Option<String>,
        #[arg(long, default_value_t = 100)]
        slow_query_ms: u64,
        #[command(flatten)]
        tls: ServerTlsArgs,
    },
    Pitr {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: String,
        #[arg(long, default_value = "default")]
        cell_id: String,
        #[arg(long)]
        to_lsn: Option<u64>,
        #[arg(long)]
        to_time: Option<String>,
        #[command(flatten)]
        coord: CoordArgs,
    },
    WalExport {
        #[arg(long)]
        storage: String,
    },
    CoordBootstrap {
        #[arg(long)]
        storage: String,
        #[arg(long, default_value = "default")]
        cell_id: String,
        #[arg(long, default_value_t = false)]
        force: bool,
        #[command(flatten)]
        coord: CoordArgs,
    },
    BenchInproc {
        #[arg(long, default_value = "memory://")]
        storage: String,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(long, default_value_t = 20_000)]
        iters: usize,
    },
}
fn storage_cfg(uri: &str, group_commit_ms: u64) -> Result<StorageConfig> {
    Ok(StorageConfig {
        object_store: ObjectStoreConfig::from_uri(uri).map_err(|e| anyhow::anyhow!(e))?,
        group_commit_interval_ms: group_commit_ms,
        ..StorageConfig::default()
    })
}
fn validate_standalone_storage(scfg: &StorageConfig, replicas: usize) -> Result<()> {
    if matches!(scfg.object_store, ObjectStoreConfig::Memory) && replicas > 0 {
        bail!(
            "standalone mode with memory:// storage cannot run with --replicas {replicas} (each node would use an isolated in-memory store); pass --replicas 0 or use a shared file:///... / s3://... storage URI"
        );
    }
    Ok(())
}
fn parse_uri(u: Option<&str>) -> Result<Option<ObjectStoreConfig>> {
    u.map(|s| ObjectStoreConfig::from_uri(s).map_err(|e| anyhow::anyhow!(e)))
        .transpose()
}
async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(e) = tokio::signal::ctrl_c().await {
            tracing::error!("failed to install Ctrl+C handler: {e}");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => {
                let _ = sig.recv().await;
            }
            Err(e) => {
                tracing::error!("failed to install SIGTERM handler: {e}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! { () = ctrl_c => tracing::info!("received SIGINT — initiating graceful shutdown"), () = terminate => tracing::info!("received SIGTERM — initiating graceful shutdown") }
}
#[tokio::main]
async fn main() -> Result<()> {
    // BUG-47d: respect RUST_LOG when set instead of overriding it with "info".
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match Cli::parse().command {
        Command::WalVoter {
            listen,
            directory,
            tls_cert,
            tls_key,
            tls_client_ca,
        } => {
            let tls = simpledb_server::tls::build_tls_acceptor(&TlsConfig {
                cert_path: tls_cert,
                key_path: tls_key,
                client_ca_path: Some(tls_client_ca),
            })?;
            tokio::select! {
                res = simpledb_storage::wal_voter::serve(listen, &directory, tls) => { res?; }
                _ = shutdown_signal() => {}
            }
        }
        Command::WalExport { storage } => {
            let ObjectStoreConfig::LocalFs { root } =
                ObjectStoreConfig::from_uri(&storage).map_err(anyhow::Error::msg)?
            else {
                bail!("wal-export requires a local file:// volume");
            };
            simpledb_storage::ObjectStoreClient::export_local_wal(std::path::Path::new(&root))?;
        }
        Command::Primary {
            listen,
            common,
            group_commit_ms,
            admin_token,
        } => {
            let (cell_id, scfg, txn_cfg, auth_cfg, opts) =
                common.resolve(group_commit_ms, admin_token, None, "simpledb-primary")?;
            let desc = format!("{:?}", scfg.object_store);
            let node =
                start_primary_node_with_options(listen, cell_id, scfg, txn_cfg, auth_cfg, opts)
                    .await?;
            tracing::info!(
                "SimpleDB Primary listening on {} (storage={desc}, ui={}/ui)",
                node.url(),
                node.url()
            );
            shutdown_signal().await;
            node.shutdown().await;
        }
        Command::Replica {
            listen,
            common,
            primary_url,
            admin_token,
            upstream_tls,
        } => {
            let (cell_id, scfg, txn_cfg, auth_cfg, opts) = common.resolve(
                None,
                admin_token,
                upstream_tls.to_config(),
                "simpledb-replica",
            )?;
            let desc = format!("{:?}", scfg.object_store);
            let node = start_replica_node_with_options(
                listen,
                cell_id,
                scfg,
                txn_cfg,
                auth_cfg,
                primary_url.clone(),
                opts,
            )
            .await?;
            tracing::info!(
                "SimpleDB Replica listening on {} (storage={desc}, primary={primary_url:?}, ui={}/ui)",
                node.url(),
                node.url()
            );
            shutdown_signal().await;
            node.shutdown().await;
        }
        Command::Router {
            listen,
            primary,
            replicas,
            cell_id,
            auth_enabled,
            admin_token,
            ha_storage,
            topology_storage,
            otlp_traces_endpoint,
            distributed,
            async_commit,
            tso_endpoint,
            coord,
            tls,
            upstream_tls,
        } => {
            let (ha_storage, topology_storage) = (
                parse_uri(ha_storage.as_deref())?,
                parse_uri(topology_storage.as_deref())?,
            );
            let ha_coordinator = match coord.coord_backend.unwrap_or(CoordBackendArg::ObjectStore) {
                CoordBackendArg::Etcd => Some(coord.to_coordinator(&cell_id)?),
                CoordBackendArg::ObjectStore => {
                    ha_storage.as_ref().map(|_| CoordinatorConfig::ObjectStore)
                }
            };
            let dist_cfg = distributed.then(|| DistributedConfig {
                enabled: true,
                async_commit,
                tso_mode: match tso_endpoint {
                    Some(ep) => TsoMode::Remote {
                        endpoints: vec![ep],
                    },
                    None => TsoMode::Embedded,
                },
                internal_auth_token: admin_token.clone(),
                ..DistributedConfig::default()
            });
            let router = start_router_node_with_options(
                listen,
                primary.clone(),
                replicas.clone(),
                RouterOptions {
                    tls: tls.to_config()?,
                    upstream_tls: upstream_tls.to_config(),
                    admin_token,
                    auth_enabled,
                    ha_storage,
                    ha_coordinator,
                    topology_storage,
                    default_cell_id: Some(cell_id),
                    otel: otlp_traces_endpoint.map(|ep| OtelConfig {
                        otlp_traces_endpoint: Some(ep),
                        service_name: "simpledb-router".into(),
                        ..OtelConfig::default()
                    }),
                    distributed: dist_cfg,
                },
            )
            .await?;
            tracing::info!(
                "SimpleDB Router listening on {} (primary={primary}, replicas={replicas:?}, ui={}/ui)",
                router.url(),
                router.url()
            );
            shutdown_signal().await;
            router.shutdown().await;
        }
        Command::Tso {
            listen,
            window_ms,
            admin_token,
            coord,
        } => {
            use axum::{
                Json, Router,
                extract::{DefaultBodyLimit, State},
                http::{HeaderMap, StatusCode},
                routing::post,
            };
            use simpledb_common::timestamp::GlobalTs;
            use simpledb_common::{DbError, const_time_eq};
            use simpledb_server::internal_dist::INTERNAL_HDR_TOKEN;
            use simpledb_server::protocol::{ApiError, extract_bearer_token, header_str};
            use simpledb_tso::{
                EtcdTsoBackend, MemoryTsoBackend, TsoAdvanceRequest, TsoAllocRequest,
                TsoAllocResponse, TsoServer, TsoWindowBackend,
            };
            use std::sync::Arc;
            let listener = tokio::net::TcpListener::bind(listen).await?;
            let bound = format!("http://{}", listener.local_addr()?);
            let backend: Arc<dyn TsoWindowBackend> =
                if coord.coord_backend == Some(CoordBackendArg::Etcd) || coord.has_etcd_overrides()
                {
                    let ecfg = coord.to_etcd_config("_global")?;
                    EtcdTsoBackend::connect(&ecfg, &bound, 6).await?
                } else {
                    MemoryTsoBackend::new(0)
                };
            let srv = TsoServer::start(backend, window_ms).await?;
            let check_auth = |tok: &Option<String>, h: &HeaderMap| -> Result<(), ApiError> {
                match tok.as_deref() {
                    Some("") => Err(ApiError(DbError::Unauthorized(
                        "TSO disabled: empty admin_token".into(),
                    ))),
                    Some(exp) => {
                        let given =
                            header_str(h, INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(h));
                        if given.is_some_and(|g| const_time_eq(g.as_bytes(), exp.as_bytes())) {
                            Ok(())
                        } else {
                            Err(ApiError(DbError::Unauthorized(
                                "invalid internal TSO auth token".into(),
                            )))
                        }
                    }
                    None => Ok(()),
                }
            };
            let state = (srv.clone(), admin_token);
            let app = Router::new()
                .route(
                    "/internal/tso/alloc",
                    post(
                        move |State((s, tok)): State<(Arc<TsoServer>, Option<String>)>,
                              h: HeaderMap,
                              Json(r): Json<TsoAllocRequest>| async move {
                            check_auth(&tok, &h)?;
                            match s.allocate_batch(r.count).await {
                                Ok((first, count)) => Ok(Json(TsoAllocResponse {
                                    first_ts: first.as_u64(),
                                    count,
                                })),
                                Err(e) => Err(ApiError(e)),
                            }
                        },
                    ),
                )
                .route(
                    "/internal/tso/advance",
                    post(
                        move |State((s, tok)): State<(Arc<TsoServer>, Option<String>)>,
                              h: HeaderMap,
                              Json(r): Json<TsoAdvanceRequest>| async move {
                            check_auth(&tok, &h)?;
                            s.try_advance_at_least(GlobalTs(r.min_ts))
                                .map_err(ApiError)?;
                            Ok::<_, ApiError>(StatusCode::OK)
                        },
                    ),
                )
                .layer(DefaultBodyLimit::max(64 * 1024))
                .with_state(state);
            tracing::info!("SimpleDB TSO Leader listening on {bound} (window_ms={window_ms})");
            axum::serve(listener, app)
                .with_graceful_shutdown(shutdown_signal())
                .await?;
            srv.shutdown();
        }
        Command::Standalone {
            listen,
            storage,
            replicas,
            group_commit_ms,
            auth_enabled,
            admin_token,
            slow_query_ms,
            tls,
        } => {
            let scfg = storage_cfg(&storage, group_commit_ms)?;
            validate_standalone_storage(&scfg, replicas)?;
            let (nopts, acfg) = (
                ServerOptions {
                    diagnostics: DiagnosticsConfig {
                        slow_query_threshold_ms: slow_query_ms,
                        ..DiagnosticsConfig::default()
                    },
                    ..ServerOptions::default()
                },
                AuthConfig {
                    auth_enabled,
                    admin_token: admin_token.clone(),
                },
            );
            let primary = start_primary_node_with_options(
                "127.0.0.1:0".parse()?,
                "default",
                scfg.clone(),
                TxnConfig::default(),
                acfg.clone(),
                nopts.clone(),
            )
            .await?;
            let (mut reps, mut rurls) =
                (Vec::with_capacity(replicas), Vec::with_capacity(replicas));
            for _ in 0..replicas {
                match start_replica_node_with_options(
                    "127.0.0.1:0".parse()?,
                    "default",
                    scfg.clone(),
                    TxnConfig::default(),
                    acfg.clone(),
                    Some(primary.url()),
                    nopts.clone(),
                )
                .await
                {
                    Ok(r) => {
                        rurls.push(r.url());
                        reps.push(r);
                    }
                    Err(e) => {
                        for old in reps {
                            old.shutdown().await;
                        }
                        primary.shutdown().await;
                        return Err(e.into());
                    }
                }
            }
            let router = match start_router_node_with_options(
                listen,
                primary.url(),
                rurls,
                RouterOptions {
                    tls: tls.to_config()?,
                    admin_token,
                    auth_enabled,
                    ..RouterOptions::default()
                },
            )
            .await
            {
                Ok(rt) => rt,
                Err(e) => {
                    for r in reps {
                        r.shutdown().await;
                    }
                    primary.shutdown().await;
                    return Err(e.into());
                }
            };
            tracing::info!(
                "SimpleDB Standalone ready at {} (1 Primary + {replicas} Replicas, storage={}, ui={}/ui)",
                router.url(),
                simpledb_common::config::redact_storage_uri(&storage),
                router.url()
            );
            shutdown_signal().await;
            router.shutdown().await;
            for r in reps {
                r.shutdown().await;
            }
            primary.shutdown().await;
        }
        Command::Pitr {
            source,
            target,
            cell_id,
            to_lsn,
            to_time,
            coord,
        } => {
            let (src, dst) = (
                parse_uri(Some(&source))?.unwrap(),
                parse_uri(Some(&target))?.unwrap(),
            );
            let pt = match (to_lsn, to_time) {
                (Some(_), Some(_)) => bail!("cannot specify both --to-lsn and --to-time"),
                (Some(lsn), None) => PitrTarget::Lsn(lsn),
                (None, Some(ts)) => PitrTarget::TimestampMs(match ts.parse() {
                    Ok(v) => v,
                    Err(_) => u64::try_from(
                        chrono::DateTime::parse_from_rfc3339(&ts)
                            .map_err(|e| anyhow::anyhow!("invalid --to-time '{ts}': {e}"))?
                            .timestamp_millis(),
                    )
                    .map_err(|_| anyhow::anyhow!("--to-time '{ts}' precedes Unix epoch"))?,
                }),
                (None, None) => bail!("must provide either --to-lsn or --to-time"),
            };
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &restore_pitr_with_coord(&src, &coord.to_coordinator(&cell_id)?, &dst, pt)
                        .await?
                )?
            );
        }
        Command::CoordBootstrap {
            storage,
            cell_id,
            force,
            coord,
        } => {
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &bootstrap_etcd_from_object_store(
                        &parse_uri(Some(&storage))?.unwrap(),
                        &coord.to_etcd_config(&cell_id)?,
                        force
                    )
                    .await?
                )?
            );
        }
        Command::BenchInproc {
            storage,
            rows,
            iters,
        } => run_inproc_bench(&storage, rows, iters).await?,
    }
    Ok(())
}
async fn run_inproc_bench(storage: &str, rows: usize, iters: usize) -> Result<()> {
    let (rows, iters) = (rows.max(1), iters.max(1));
    let node = start_primary_node(
        "127.0.0.1:0".parse()?,
        "bench",
        storage_cfg(storage, 2)?,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await?;
    let (sql, t, opts) = (node.state.sql(), TenantContext::default_tenant(), |d| {
        QueryRequestOpts {
            durability: d,
            ..QueryRequestOpts::default()
        }
    });
    for ddl in [
        "CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64), cnt BIGINT)",
        "CREATE TABLE ev (id BIGINT PRIMARY KEY, payload JSON NOT NULL)",
        "CREATE INDEX idx_ev ON ev (payload) USING INVERTED",
    ] {
        sql.execute(&t, opts(Durability::Sync), ddl, &[]).await?;
    }
    let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"];
    for i in 1..=rows {
        sql.execute(
            &t,
            opts(Durability::Async),
            "INSERT INTO kv (id, val, cnt) VALUES (?, ?, 0)",
            &[Datum::Int64(i as i64), Datum::String(format!("v{i}"))],
        )
        .await?;
        sql.execute(
            &t,
            opts(Durability::Async),
            "INSERT INTO ev (id, payload) VALUES (?, ?)",
            &[
                Datum::Int64(i as i64),
                Datum::String(format!(
                    r#"{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}"#,
                    cities[i % 5],
                    (i % 100) + 1
                )),
            ],
        )
        .await?;
    }
    let sel_sql = "SELECT id, val, cnt FROM kv WHERE id = ?";
    let _ = sql
        .execute(&t, opts(Durability::Sync), sel_sql, &[Datum::Int64(1)])
        .await?;
    let time_loop =
        |n: usize, dur: Durability, q: &'static str, pfn: Box<dyn Fn(usize) -> Datum>| {
            let (sql, t) = (&sql, &t);
            async move {
                let t0 = Instant::now();
                for i in 0..n {
                    sql.execute(t, opts(dur), q, &[pfn(i)]).await?;
                }
                Ok::<_, anyhow::Error>(t0.elapsed())
            }
        };
    let dt_sel = time_loop(
        iters,
        Durability::Sync,
        sel_sql,
        Box::new(move |i| Datum::Int64(((i % rows) + 1) as i64)),
    )
    .await?;
    sql.storage().compact_now(0).await?;
    let _ = time_loop(
        rows,
        Durability::Sync,
        sel_sql,
        Box::new(|i| Datum::Int64((i + 1) as i64)),
    )
    .await?;
    let dt_sst = time_loop(
        iters,
        Durability::Sync,
        sel_sql,
        Box::new(move |i| Datum::Int64(((i % rows) + 1) as i64)),
    )
    .await?;
    let j_iters = (iters / 4).max(1);
    let dt_json = time_loop(
        j_iters,
        Durability::Sync,
        "SELECT id, payload->>'$.user.city' FROM ev WHERE payload->>'$.user.city' = ? LIMIT 10",
        Box::new(move |i| Datum::String(cities[i % 5].into())),
    )
    .await?;
    let w_iters = (iters / 4).max(1);
    let dt_upd = time_loop(
        w_iters,
        Durability::Async,
        "UPDATE kv SET cnt = cnt + 1 WHERE id = ?",
        Box::new(move |i| Datum::Int64(((i % rows) + 1) as i64)),
    )
    .await?;
    println!(
        "=== SimpleDB In-Process Micro-Bench (storage={storage}, rows={rows}) ===\nPoint SELECT (MemTable): {:.0} ops/s ({:.2} us/op)\nPoint SELECT (SST):      {:.0} ops/s ({:.2} us/op)\nJSON Inverted LIMIT 10:  {:.0} ops/s ({:.2} us/op)\nPoint UPDATE (Async):    {:.0} ops/s ({:.2} us/op)",
        iters as f64 / dt_sel.as_secs_f64(),
        dt_sel.as_secs_f64() * 1e6 / iters as f64,
        iters as f64 / dt_sst.as_secs_f64(),
        dt_sst.as_secs_f64() * 1e6 / iters as f64,
        j_iters as f64 / dt_json.as_secs_f64(),
        dt_json.as_secs_f64() * 1e6 / j_iters as f64,
        w_iters as f64 / dt_upd.as_secs_f64(),
        dt_upd.as_secs_f64() * 1e6 / w_iters as f64
    );
    node.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_v20_standalone_memory_replicas_validation() {
        let mem = storage_cfg("memory://", 5).unwrap();
        assert!(validate_standalone_storage(&mem, 2).is_err());
        assert!(validate_standalone_storage(&mem, 0).is_ok());
        assert!(
            validate_standalone_storage(
                &storage_cfg("file:///tmp/simpledb_v20_test", 5).unwrap(),
                2
            )
            .is_ok()
        );
    }
    #[test]
    fn test_v20_ha_cli_flags_preserve_file_ha_config() {
        let dir = std::env::temp_dir().join(format!("smdb_v20_cfg_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("node.json");
        std::fs::write(&cfg_path, serde_json::json!({ "cell_id": "cell-x", "ha": { "enabled": false, "node_id": "file-node-1", "advertise_url": "http://10.0.0.1:8080", "lease_ttl_ms": 9500, "auto_promote": false, "router_url": "http://10.0.0.9:8000", "router_admin_token": "file-router-tok" } }).to_string()).unwrap();
        let cli = Cli::try_parse_from([
            "simpledb",
            "primary",
            "--config",
            cfg_path.to_str().unwrap(),
            "--ha-enabled",
            "--auto-promote",
        ])
        .unwrap();
        let Command::Primary { common, .. } = cli.command else {
            panic!("expected Primary")
        };
        let (_, _, _, _, opts) = common
            .resolve(None, None, None, "simpledb-primary")
            .unwrap();
        let ha = opts.ha.expect("merged HaConfig must be present");
        assert!(
            ha.enabled && ha.auto_promote && ha.node_id == "file-node-1" && ha.lease_ttl_ms == 9500
        );
        assert_eq!(ha.advertise_url.as_deref(), Some("http://10.0.0.1:8080"));
        assert_eq!(ha.router_url.as_deref(), Some("http://10.0.0.9:8000"));
        assert_eq!(ha.router_admin_token.as_deref(), Some("file-router-tok"));
        let _ = std::fs::remove_dir_all(&dir);
    }
}
