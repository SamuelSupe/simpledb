use anyhow::{Result, bail, ensure};
use clap::{Args, Parser, Subcommand, ValueEnum};
use simpledb_catalog::EtcdGlobalCatalog;
mod managed_node;
mod server_cmd;
use simpledb_common::cluster::{ManagedClusterSpec, derive_ls_url};
use simpledb_common::config::{
    AuditSinkConfig, AuthConfig, ClientTlsConfig, CoordinatorConfig as CoordCfg, DiagnosticsConfig,
    DistributedConfig, EtcdConfig, EtcdCoordMode, HaConfig, NodeFileConfig,
    ObjectStoreConfig as Osc, OtelConfig, StorageConfig, TlsConfig, TsoMode, TxnConfig,
};
use simpledb_common::{Datum, Durability as Dur, TenantContext};
use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{
    DataNodeOptions, LsMountConfig, RunningNode, ServerOptions, attach_managed_dr_to_mounts,
    build_managed_datanode_mounts,
    build_single_managed_mount, start_datanode, start_primary_node,
    start_primary_node_with_options, start_replica_node_with_options,
};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PitrTarget, bootstrap_etcd_from_object_store, restore_pitr_with_coord};
use std::net::SocketAddr;
use std::time::Instant;
use tracing_subscriber::EnvFilter;
macro_rules! set_opt {
    ($($d:expr => $s:expr),* $(,)?) => { $(if let Some(v) = ($s).as_ref() { $d = v.clone(); })* };
    (some $($d:expr => $s:expr),* $(,)?) => { $(if let Some(v) = ($s).as_ref() { $d = Some(v.clone()); })* };
}
macro_rules! def_args {
    ($($(#[$m:meta])* struct $n:ident { $($(#[$fm:meta])* $f:ident : $t:ty),* $(,)? })*) => {
        $(#[derive(Args, Debug, Clone)] $(#[$m])* struct $n { $($(#[$fm])* $f: $t),* })*
    };
}
macro_rules! def_enums {
    ($($(#[$m:meta])* enum $n:ident {
        $($(#[$vm:meta])* $v:ident $( ( $($tt:ty),* $(,)? ) )? $( { $($(#[$fm:meta])* $f:ident : $ft:ty),* $(,)? } )?),* $(,)?
    })*) => {
        $($(#[$m])* enum $n { $($(#[$vm])* $v $( ( $($tt),* ) )? $( { $($(#[$fm])* $f: $ft),* } )?,)* })*
    };
}
macro_rules! fns {
    () => {}; ($(#[$m:meta])* fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    }; ($(#[$m:meta])* async fn $f:ident($($a:tt)*) $(-> $r:ty)? => $b:expr; $($t:tt)*) => {
        $(#[$m])* async fn $f($($a)*) $(-> $r)? { $b }
        fns!($($t)*);
    };
}
fns! {
    fn parse_uri(u: &str) -> Result<Osc> => Osc::from_uri(u).map_err(|e| anyhow::anyhow!(e));
    fn storage_cfg(uri: &str, gc_ms: u64) -> Result<StorageConfig> => Ok(StorageConfig { object_store: parse_uri(uri)?, group_commit_interval_ms: gc_ms, ..Default::default() });
    fn validate_standalone_storage(scfg: &StorageConfig, replicas: usize) -> Result<()> => { ensure!(!(matches!(scfg.object_store, Osc::Memory) && replicas > 0), "standalone mode with memory:// storage cannot run with --replicas {replicas} (each node would use an isolated in-memory store); pass --replicas 0 or use a shared file:///... / s3://... storage URI"); Ok(()) };
    fn merge_ctls(base: Option<ClientTlsConfig>, ca: &Option<String>, cert: &Option<String>, key: &Option<String>) -> Option<ClientTlsConfig> => { if ca.is_none() && cert.is_none() && key.is_none() { return base; } let mut c = base.unwrap_or_default(); set_opt! { some c.ca_cert_path => ca, c.client_cert_path => cert, c.client_key_path => key }; Some(c) };
    fn merge_otel(ep: Option<&String>, svc: &str, base: Option<OtelConfig>) -> Option<OtelConfig> => { let Some(ep) = ep else { return base }; let mut c = base.unwrap_or_else(|| OtelConfig { service_name: svc.into(), ..Default::default() }); c.otlp_traces_endpoint = Some(ep.clone()); Some(c) };
    async fn fail_sig(name: &str, e: std::io::Error) => { tracing::error!("failed to install {name} handler: {e}"); std::future::pending::<()>().await; };
    async fn run_served(msg: String, sd: impl std::future::Future<Output = ()>) => { tracing::info!("{msg}"); shutdown_signal().await; sd.await; };
    async fn shutdown_nodes(reps: Vec<RunningNode>, p: RunningNode) => { for r in reps { r.shutdown().await; } p.shutdown().await; };
    async fn bench_loop(sql: &SqlEngine, t: &TenantContext, n: usize, dur: Dur, q: &str, f: impl Fn(usize) -> Datum) -> Result<f64> => { let (o, t0) = (QueryRequestOpts { durability: dur, ..Default::default() }, Instant::now()); for i in 0..n { sql.execute(t, o.clone(), q, &[f(i)]).await?; } Ok(t0.elapsed().as_secs_f64()) };
    async fn run_data_node(listen: SocketAddr, common: NodeCommon, gc_ms: Option<u64>, tok: Option<String>, rep: Option<Option<String>>, ctls: Option<ClientTlsConfig>) -> Result<()> => { let is_rep = rep.is_some(); let (cid, scfg, txn, auth, opts) = common.resolve(gc_ms, tok, ctls, if is_rep { "simpledb-replica" } else { "simpledb-primary" })?; let desc = format!("{:?}", scfg.object_store); let (node, extra) = match rep { None => (start_primary_node_with_options(listen, cid, scfg, txn, auth, opts).await?, String::new()), Some(p) => { let ex = format!(", primary={p:?}"); (start_replica_node_with_options(listen, cid, scfg, txn, auth, p, opts).await?, ex) } }; let (u, k) = (node.url(), if is_rep { "Replica" } else { "Primary" }); run_served(format!("SimpleDB {k} listening on {u} (storage={desc}{extra}, ui={u}/ui)"), node.shutdown()).await; Ok(()) };
    async fn run_pitr(a: PitrArgs) -> Result<()> => { let (src, dst) = (parse_uri(&a.source)?, parse_uri(&a.target)?); let pt = match (a.to_lsn, a.to_time) { (Some(_), Some(_)) => bail!("cannot specify both --to-lsn and --to-time"), (None, None) => bail!("must provide either --to-lsn or --to-time"), (Some(l), None) => PitrTarget::Lsn(l), (None, Some(ts)) => PitrTarget::TimestampMs(if let Ok(v) = ts.parse() { v } else { u64::try_from(chrono::DateTime::parse_from_rfc3339(&ts).map_err(|e| anyhow::anyhow!("invalid --to-time '{ts}': {e}"))?.timestamp_millis()).map_err(|_| anyhow::anyhow!("--to-time '{ts}' precedes Unix epoch"))? }) }; println!("{}", serde_json::to_string_pretty(&restore_pitr_with_coord(&src, &a.coord.to_coordinator(&a.cell_id), &dst, pt).await?)?); Ok(()) };
}
#[derive(Parser, Debug)]
#[command(name = "simpledb", about = "Cloud-native Rust OLTP database over HTTP + Apache OpenDAL Object Storage")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}
def_enums! {
    #[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
    enum CoordBackendArg { ObjectStore, Etcd }
    #[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)]
    enum EtcdModeArg { Full, LeaseOnly }
    #[derive(Subcommand, Debug)]
    enum ClusterCmd {
        /// Verify a new Multi-Raft cluster manifest without opening a store or contacting peers.
        ValidateNative { #[arg(long)] file: String },
        /// Offline validate a managed cluster spec JSON file.
        Validate { #[arg(long)] file: String },
        /// Apply a managed cluster spec atomically into etcd `_global/ha/spec`.
        Apply { #[arg(long)] file: String, #[arg(long)] adopt_existing: bool, #[arg(long, default_value_t = 0)] expected_revision: i64, #[command(flatten)] coord: CoordArgs },
        /// Inspect managed cluster health, per-LS leaders, redundancy, and balance status.
        Status { #[arg(long)] managed_cluster: String, #[arg(long, default_value = "json")] format: String, #[command(flatten)] coord: CoordArgs },
        /// M2.2: Trigger a zero-data-loss controlled primary handoff for a LogStream.
        Handoff { #[arg(long)] managed_cluster: String, #[arg(long)] ls: String, #[arg(long)] to: String, #[arg(long, default_value_t = 2_000)] max_wait_ms: u64, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[command(flatten)] coord: CoordArgs },
        /// Decoupled Dual-Plane S3 Disaster Recovery (status / verify / plan / restore / resume / activate).
        Recovery { #[command(subcommand)] cmd: RecoveryCmd },
    }
    #[derive(Subcommand, Debug)]
    enum RecoveryCmd {
        /// Inspect current DR generation, meta_seq, safe checkpoint, and streams from S3.
        Status { #[arg(long)] root: String },
        /// Verify control-plane meta-log hash chain and all per-LS S3 commit chains & digests.
        Verify { #[arg(long)] root: String, #[arg(long)] data_root: String, #[arg(long, default_value_t = false)] full: bool },
        /// Generate a read-only deterministic recovery plan against a fresh target etcd cluster.
        Plan { #[arg(long)] root: String, #[arg(long)] data_root: String, #[arg(long, required = true, value_delimiter = ',')] target_etcd: Vec<String>, #[arg(long, default_value = "/simpledb")] etcd_prefix: String },
        /// Restore cluster metadata and all LogStreams from S3 into a fresh target etcd cluster.
        Restore { #[arg(long)] root: String, #[arg(long)] data_root: String, #[arg(long, required = true, value_delimiter = ',')] target_etcd: Vec<String>, #[arg(long, default_value = "/simpledb")] etcd_prefix: String, #[arg(long)] job: String, #[arg(long)] plan: Option<String>, #[arg(long, default_value_t = false)] force: bool, #[arg(long, default_value_t = false)] activate: bool },
        /// Resume an interrupted DR restore job idempotently.
        Resume { #[arg(long)] root: String, #[arg(long)] data_root: String, #[arg(long, required = true, value_delimiter = ',')] target_etcd: Vec<String>, #[arg(long, default_value = "/simpledb")] etcd_prefix: String, #[arg(long)] job: String, #[arg(long, default_value_t = false)] activate: bool },
        /// Promote a READY restored generation to ACTIVE after quarantined startup & Percolator sweep.
        Activate { #[arg(long)] root: String, #[arg(long)] job: String },
    }
    #[derive(Subcommand, Debug)]
    enum Command {
        /// Manage stateless Multi-LS HA cluster specs and inspect cluster state.
        Cluster { #[command(subcommand)] cmd: ClusterCmd },
        WalVoter {
            #[arg(long, required = true, value_delimiter = ',')] listen: Vec<SocketAddr>,
            /// Share one journal between distinct Cell ports. Use a new directory and keep the same port set on restart.
            #[arg(long)] shared_wal: bool,
            /// Phase 2.2: Single-port Multi-LS Shared Log Service (unlimited dynamic LsIds, sharded disk writers).
            #[arg(long, default_value_t = false)] multi_ls: bool,
            #[arg(long, default_value_t = simpledb_storage::wal_voter::DEFAULT_MULTI_LS_SHARDS)] log_shards: usize,
            /// M0.3: Open Multi-LS voter in read-only quarantine mode (rejects Prepare/Append/DeleteLs/RetireLs; InspectLs only).
            #[arg(long, default_value_t = false)] restore_quarantine: bool,
            #[arg(long)] directory: std::path::PathBuf, #[arg(long)] tls_cert: String, #[arg(long)] tls_key: String, #[arg(long)] tls_client_ca: String
        }, DataNode(DataNodeArgs),
        /// Run a distributed Router and a managed Multi-LS DataNode together.
        Server(server_cmd::ServerArgs),
        Primary { #[arg(long, default_value = "127.0.0.1:8080")] listen: SocketAddr, #[command(flatten)] common: NodeCommon, #[arg(long)] group_commit_ms: Option<u64>, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String> },
        Replica { #[arg(long, default_value = "127.0.0.1:8081")] listen: SocketAddr, #[command(flatten)] common: NodeCommon, #[arg(long)] primary_url: Option<String>, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[command(flatten)] upstream_tls: ClientTlsArgs },
        Router(RouterArgs), Tso(TsoArgs), Standalone(StandaloneArgs), Pitr(PitrArgs), WalExport { #[arg(long)] storage: String },
        CoordBootstrap { #[arg(long)] storage: String, #[arg(long, default_value = "default")] cell_id: String, #[arg(long, default_value_t = false)] force: bool, #[command(flatten)] coord: CoordArgs },
        BenchInproc { #[arg(long, default_value = "memory://")] storage: String, #[arg(long, default_value_t = 500)] rows: usize, #[arg(long, default_value_t = 20_000)] iters: usize },
    }
}
def_args! {
    struct CoordArgs {
        #[arg(long, env = "SIMPLEDB_COORD_BACKEND", value_enum)] coord_backend: Option<CoordBackendArg>, #[arg(long, env = "SIMPLEDB_ETCD_ENDPOINTS", value_delimiter = ',')] etcd_endpoints: Vec<String>,
        #[arg(long, env = "SIMPLEDB_ETCD_PREFIX")] etcd_prefix: Option<String>, #[arg(long, env = "SIMPLEDB_ETCD_MODE", value_enum)] etcd_mode: Option<EtcdModeArg>,
        #[arg(long, env = "SIMPLEDB_ETCD_USERNAME")] etcd_username: Option<String>, #[arg(long, env = "SIMPLEDB_ETCD_PASSWORD")] etcd_password: Option<String>,
        #[arg(long)] etcd_ca_cert: Option<String>, #[arg(long)] etcd_client_cert: Option<String>, #[arg(long)] etcd_client_key: Option<String>,
    }
    struct ServerTlsArgs { #[arg(long)] tls_cert: Option<String>, #[arg(long)] tls_key: Option<String>, #[arg(long)] tls_client_ca: Option<String> }
    struct ClientTlsArgs { #[arg(long)] tls_ca: Option<String>, #[arg(long)] tls_client_cert: Option<String>, #[arg(long)] tls_client_key: Option<String> }
    struct HaArgs {
        #[arg(long, default_value_t = false)] ha_enabled: bool, #[arg(long, env = "SIMPLEDB_NODE_ID")] node_id: Option<String>, #[arg(long, env = "SIMPLEDB_ADVERTISE_URL")] advertise_url: Option<String>,
        #[arg(long)] lease_ttl_ms: Option<u64>, #[arg(long, default_value_t = false)] auto_promote: bool, #[arg(long, env = "SIMPLEDB_ROUTER_URL")] router_url: Option<String>, #[arg(long, env = "SIMPLEDB_ROUTER_ADMIN_TOKEN")] router_admin_token: Option<String>,
    }
    struct ObsArgs { #[arg(long)] audit_storage: Option<String>, #[arg(long)] audit_webhook: Option<String>, #[arg(long, env = "SIMPLEDB_AUDIT_WEBHOOK_SECRET")] audit_webhook_secret: Option<String>, #[arg(long)] otlp_logs_endpoint: Option<String>, #[arg(long)] otlp_traces_endpoint: Option<String> }
    struct NodeCommon {
        #[arg(long)] config: Option<String>, #[arg(long, env = "SIMPLEDB_STORAGE")] storage: Option<String>, #[arg(long, env = "SIMPLEDB_CELL_ID")] cell_id: Option<String>, #[arg(long)] cache_dir: Option<String>,
        #[arg(long, default_value_t = false)] auth_enabled: bool, #[arg(long)] slow_query_ms: Option<u64>, #[arg(long, env = "SIMPLEDB_COMPACTION_IO_LIMIT_BPS")] compaction_io_limit_bps: Option<u64>,
        #[command(flatten)] coord: CoordArgs, #[command(flatten)] tls: ServerTlsArgs, #[command(flatten)] ha: HaArgs, #[command(flatten)] obs: ObsArgs,
    }
    struct RouterArgs {
        #[arg(long, default_value = "127.0.0.1:8000")] listen: SocketAddr,
        #[arg(long, env = "SIMPLEDB_MANAGED_CLUSTER")] managed_cluster: Option<String>,
        #[arg(long)] primary: Option<String>,
        #[arg(long, value_delimiter = ',')] replicas: Vec<String>,
        #[arg(long, env = "SIMPLEDB_CELL_ID")] cell_id: Option<String>,
        #[arg(long, default_value_t = false)] auth_enabled: bool, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[arg(long, env = "SIMPLEDB_HA_STORAGE")] ha_storage: Option<String>, #[arg(long, env = "SIMPLEDB_TOPOLOGY_STORAGE")] topology_storage: Option<String>,
        #[arg(long)] otlp_traces_endpoint: Option<String>, #[arg(long, env = "SIMPLEDB_DISTRIBUTED", default_value_t = false)] distributed: bool, #[arg(long, env = "SIMPLEDB_ASYNC_COMMIT", default_value_t = true, num_args = 0..=1, default_missing_value = "true", action = clap::ArgAction::Set)] async_commit: bool,
        #[arg(long, env = "SIMPLEDB_REBALANCE_INTERVAL_SECS", default_value_t = 0)] rebalance_interval_secs: u64, #[arg(long, env = "SIMPLEDB_AUTO_SPLIT_BYTES", default_value_t = 0)] auto_split_bytes: u64, #[arg(long, env = "SIMPLEDB_PITR_RETENTION_SECS", default_value_t = 0)] pitr_retention_secs: u64,
        #[arg(long, env = "SIMPLEDB_TSO_ENDPOINT")] tso_endpoint: Option<String>, #[arg(long, env = "SIMPLEDB_ADVERTISE_URL")] advertise_url: Option<String>,
        #[command(flatten)] coord: CoordArgs, #[command(flatten)] tls: ServerTlsArgs, #[command(flatten)] upstream_tls: ClientTlsArgs,
    }
    struct TsoArgs { #[arg(long, default_value = "127.0.0.1:8010")] listen: SocketAddr, #[arg(long, env = "SIMPLEDB_ADVERTISE_URL")] advertise_url: Option<String>, #[arg(long, default_value_t = 3_000)] window_ms: u64, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[command(flatten)] coord: CoordArgs }
    struct StandaloneArgs { #[arg(long, default_value = "127.0.0.1:8000")] listen: SocketAddr, #[arg(long, default_value = "file:///tmp/simpledb")] storage: String, #[arg(long, default_value_t = 2)] replicas: usize, #[arg(long, default_value_t = 5)] group_commit_ms: u64, #[arg(long, default_value_t = false)] auth_enabled: bool, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[arg(long, default_value_t = 100)] slow_query_ms: u64, #[command(flatten)] tls: ServerTlsArgs }
    struct PitrArgs { #[arg(long)] source: String, #[arg(long)] target: String, #[arg(long, default_value = "default")] cell_id: String, #[arg(long)] to_lsn: Option<u64>, #[arg(long)] to_time: Option<String>, #[command(flatten)] coord: CoordArgs }
    struct DataNodeArgs {
        #[arg(long, default_value = "127.0.0.1:8080")] listen: SocketAddr,
        #[arg(long, env = "SIMPLEDB_MANAGED_CLUSTER")] managed_cluster: Option<String>,
        #[arg(long, env = "SIMPLEDB_NODE_ID")] node_id: Option<String>,
        #[arg(long, env = "SIMPLEDB_STORAGE")] storage: Option<String>,
        #[arg(long, value_delimiter = ',')] shards: Option<Vec<String>>,
        #[arg(long)] cache_dir: Option<String>,
        #[arg(long, default_value_t = 0)] l2_cache_bytes: u64,
        #[arg(long)] memory_limit_bytes: Option<u64>,
        #[arg(long)] worker_threads: Option<usize>,
        #[arg(long)] bg_threads: Option<usize>,
        #[arg(long, default_value_t = false)] auth_enabled: bool,
        #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>,
        #[arg(long, value_delimiter = ',')] wal_voters: Vec<String>,
        #[arg(long, default_value_t = false)] replicated_wal: bool,
        #[command(flatten)] coord: CoordArgs,
        #[command(flatten)] tls: ServerTlsArgs,
        #[command(flatten)] voter_tls: ClientTlsArgs,
    }
}

impl CoordArgs {
    fns! {
        fn has_etcd_overrides(&self) -> bool => !self.etcd_endpoints.is_empty() || self.etcd_mode.is_some() || [&self.etcd_prefix, &self.etcd_username, &self.etcd_password, &self.etcd_ca_cert, &self.etcd_client_cert, &self.etcd_client_key].iter().any(|o| o.is_some());
        fn is_etcd(&self) -> bool => self.coord_backend == Some(CoordBackendArg::Etcd) || self.has_etcd_overrides();
        fn supports_managed(&self) -> bool => self.is_etcd() && self.coord_backend != Some(CoordBackendArg::ObjectStore) && self.etcd_mode != Some(EtcdModeArg::LeaseOnly);
        fn to_etcd_config(&self, cell_id: &str) -> EtcdConfig => self.merge_etcd(cell_id, None);
        fn to_coordinator(&self, cell_id: &str) -> CoordCfg => self.merge_into(cell_id, CoordCfg::ObjectStore);
        #[allow(clippy::possible_missing_else)] fn merge_etcd(&self, cell_id: &str, base: Option<EtcdConfig>) -> EtcdConfig => { let mut c = base.unwrap_or_else(|| EtcdConfig { cell_id: cell_id.into(), ..Default::default() }); c.cell_id = cell_id.into(); if !self.etcd_endpoints.is_empty() { c.endpoints = self.etcd_endpoints.clone(); } if let Some(m) = self.etcd_mode { c.mode = match m { EtcdModeArg::Full => EtcdCoordMode::Full, EtcdModeArg::LeaseOnly => EtcdCoordMode::LeaseOnly }; } set_opt! { c.prefix => self.etcd_prefix }; set_opt! { some c.username => self.etcd_username, c.password => self.etcd_password }; c.tls = merge_ctls(c.tls, &self.etcd_ca_cert, &self.etcd_client_cert, &self.etcd_client_key); c };
        // BUG-88 + SRV-P1-7: honor CLI/env etcd overrides without clobbering file config.
        fn merge_into(&self, cell_id: &str, base: CoordCfg) -> CoordCfg => if self.coord_backend == Some(CoordBackendArg::ObjectStore) { CoordCfg::ObjectStore } else { match (base, self.is_etcd()) { (CoordCfg::Etcd(ec), true) => CoordCfg::Etcd(self.merge_etcd(cell_id, Some(ec))), (CoordCfg::Etcd(mut ec), false) => { ec.cell_id = cell_id.into(); CoordCfg::Etcd(ec) } (_, true) => CoordCfg::Etcd(self.merge_etcd(cell_id, None)), (other, false) => other } };
    }
}
impl ServerTlsArgs {
    fns! {
        fn to_config(&self) -> Result<Option<TlsConfig>> => self.merge_into(None);
        fn merge_into(&self, base: Option<TlsConfig>) -> Result<Option<TlsConfig>> => { ensure!(self.tls_cert.is_some() == self.tls_key.is_some(), "both --tls-cert and --tls-key must be provided together"); let Some(mut cfg) = (match (&self.tls_cert, &self.tls_key) { (Some(c), Some(k)) => Some(TlsConfig { cert_path: c.clone(), key_path: k.clone(), client_ca_path: base.and_then(|b| b.client_ca_path) }), _ => base }) else { ensure!(self.tls_client_ca.is_none(), "--tls-client-ca requires TLS cert/key (via flags or config file)"); return Ok(None); }; set_opt! { some cfg.client_ca_path => self.tls_client_ca }; Ok(Some(cfg)) };
    }
}
impl ClientTlsArgs {
    fns! { fn to_config(&self) -> Option<ClientTlsConfig> => merge_ctls(None, &self.tls_ca, &self.tls_client_cert, &self.tls_client_key); }
}
impl HaArgs {
    fns! {
        fn merge_into(&self, base: Option<HaConfig>) -> Option<HaConfig> => { let on = self.ha_enabled || self.auto_promote; let mut c = base.or_else(|| on.then(|| HaConfig { enabled: true, ..Default::default() }))?; c.enabled |= on; c.auto_promote |= self.auto_promote; set_opt! { c.node_id => self.node_id, c.lease_ttl_ms => self.lease_ttl_ms }; set_opt! { some c.advertise_url => self.advertise_url, c.router_url => self.router_url, c.router_admin_token => self.router_admin_token }; Some(c) };
    }
}
impl ObsArgs {
    fns! {
        fn merge_audit_sink(&self, base: Option<AuditSinkConfig>) -> Result<Option<AuditSinkConfig>> => { let mut c = base.unwrap_or_default(); if let Some(u) = self.audit_storage.as_deref() { c.object_store = Some(parse_uri(u)?); } set_opt! { some c.webhook_url => self.audit_webhook, c.webhook_secret => self.audit_webhook_secret, c.otlp_logs_endpoint => self.otlp_logs_endpoint }; Ok(c.is_enabled().then_some(c)) };
    }
}
impl NodeCommon {
    fn resolve(
        &self, cli_gc_ms: Option<u64>, cli_tok: Option<String>, cli_ctls: Option<ClientTlsConfig>, svc: &str,
    ) -> Result<(String, StorageConfig, TxnConfig, AuthConfig, ServerOptions)> {
        let f_opt = self.config.as_deref().map(NodeFileConfig::load_from_json_file);
        let file = f_opt.transpose()?.unwrap_or_default(); let file_etcd_cid = match &file.storage {
            Some(s) => match &s.coordinator {
                CoordCfg::Etcd(ec) if !ec.cell_id.is_empty() && ec.cell_id != "default" => { Some(ec.cell_id.clone()) }
                _ => None,
            }, None => None,
        }; let cid = self.cell_id.clone().or(file.cell_id).or(file_etcd_cid).unwrap_or_else(|| "default".into());
        let mut scfg = file.storage.unwrap_or_else(|| StorageConfig {
            object_store: Osc::LocalFs { root: "/tmp/simpledb".into() },..Default::default()
        }); if let Some(ref uri) = self.storage { scfg.object_store = parse_uri(uri)?; }
        set_opt! { scfg.group_commit_interval_ms => cli_gc_ms, scfg.compaction_io_limit_bytes_per_sec => self.compaction_io_limit_bps };
        set_opt! { some scfg.local_disk_cache_dir => self.cache_dir }; scfg.coordinator = self.coord.merge_into(&cid, scfg.coordinator);
        let mut auth = file.auth.unwrap_or_default(); auth.auth_enabled |= self.auth_enabled;
        set_opt! { some auth.admin_token => cli_tok.filter(|s| !s.trim().is_empty()) }; let mut diagnostics = file.diagnostics.unwrap_or_default();
        set_opt! { diagnostics.slow_query_threshold_ms => self.slow_query_ms }; let ha = self.ha.merge_into(file.ha);
        let bad_wal = ha.as_ref().is_some_and(|h| h.enabled) || svc != "simpledb-primary";
        ensure!(!(scfg.local_append_wal && bad_wal), "local append WAL requires a private primary without HA"); let client_tls = match cli_ctls {
            Some(c) => merge_ctls(file.client_tls, &c.ca_cert_path, &c.client_cert_path, &c.client_key_path), None => file.client_tls,
        }; let opts = ServerOptions {
            tls: self.tls.merge_into(file.tls)?, client_tls, diagnostics, ha,
            audit_sink: self.obs.merge_audit_sink(file.audit_sink)?, otel: merge_otel(self.obs.otlp_traces_endpoint.as_ref(), svc, file.otel),
            oidc: file.oidc,
        }; Ok((cid, scfg, file.txn.unwrap_or_default(), auth, opts))
    }
}

async fn shutdown_signal() {
    let ctrl_c = async { if let Err(e) = tokio::signal::ctrl_c().await { fail_sig("Ctrl+C", e).await; } };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut sig) => { let _ = sig.recv().await; }
            Err(e) => fail_sig("SIGTERM", e).await,
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>(); tokio::select! {
        () = ctrl_c => tracing::info!("received SIGINT — initiating graceful shutdown"),
        () = term => tracing::info!("received SIGTERM — initiating graceful shutdown"),
    }
}

fn main() -> Result<()> {
    let cli = Cli::parse();
    let (fg_workers, bg_workers) = match &cli.command { Command::DataNode(a) => (a.worker_threads, a.bg_threads), Command::Server(a) => a.workers(), _ => (None, None) };
    let mut fg_builder = tokio::runtime::Builder::new_multi_thread(); fg_builder.thread_stack_size(8 * 1024 * 1024).enable_all();
    if let Some(w) = fg_workers.filter(|&n| n > 0) { fg_builder.worker_threads(w); }
    let bg_rt = bg_workers.filter(|&n| n > 0).map(|w| {
        tokio::runtime::Builder::new_multi_thread().worker_threads(w).thread_name("simpledb-bg").thread_stack_size(8 * 1024 * 1024)
            .enable_all().build()
    }).transpose()?; let bg_handle = bg_rt.as_ref().map(|r| r.handle().clone());
    let sql_rt = matches!(cli.command, Command::Server(_)).then(|| {
        tokio::runtime::Builder::new_multi_thread().thread_name("simpledb-router")
            .thread_stack_size(8 * 1024 * 1024).enable_all().build()
    }).transpose()?;
    let sql = sql_rt.as_ref().map(|r| r.handle().clone());
    fg_builder.build()?.block_on(async_main(cli, bg_handle, sql))
}

async fn async_main(cli: Cli, bg_runtime: Option<tokio::runtime::Handle>, sql: Option<tokio::runtime::Handle>) -> Result<()> {
    let f = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")); tracing_subscriber::fmt().with_env_filter(f).init();
    match cli.command {
        Command::Cluster { cmd } => run_cluster_cmd(cmd).await?,
        Command::WalVoter { listen, shared_wal, multi_ls, log_shards, restore_quarantine, directory, tls_cert, tls_key, tls_client_ca } => {
            let cfg = TlsConfig { cert_path: tls_cert, key_path: tls_key, client_ca_path: Some(tls_client_ca) };
            let tls = simpledb_server::tls::build_tls_acceptor(&cfg)?;
            ensure!(shared_wal || listen.len() == 1, "multiple WAL voter ports require --shared-wal");
            ensure!(!restore_quarantine || multi_ls, "--restore-quarantine requires --multi-ls");
            tokio::select! {
                res = async {
                    if multi_ls { simpledb_storage::wal_voter::serve_multi_ls_with_quarantine(listen[0], &directory, log_shards, tls, restore_quarantine).await } else if shared_wal { simpledb_storage::wal_voter::serve_shared(&listen, &directory, tls).await } else { simpledb_storage::wal_voter::serve(listen[0], &directory, tls).await }
                } => { res?; }
                _ = shutdown_signal() => {}
            }
        }
        Command::Server(a) => server_cmd::run(a, bg_runtime, sql.expect("server SQL runtime")).await?,
        Command::DataNode(a) => run_datanode_cmd(a, bg_runtime).await?,
        Command::WalExport { storage } => {
            let Osc::LocalFs { root } = parse_uri(&storage)? else { bail!("wal-export requires a local file:// volume"); };
            simpledb_storage::ObjectStoreClient::export_local_wal(std::path::Path::new(&root))?;
        }
        Command::Primary { listen, common, group_commit_ms, admin_token } => { run_data_node(listen, common, group_commit_ms, admin_token, None, None).await?; }
        Command::Replica { listen, common, primary_url, admin_token, upstream_tls } => { let ctls = upstream_tls.to_config(); run_data_node(listen, common, None, admin_token, Some(primary_url), ctls).await?; }
        Command::Router(a) => run_router(a).await?, Command::Tso(a) => run_tso(a).await?,
        Command::Standalone(a) => run_standalone(a).await?, Command::Pitr(a) => run_pitr(a).await?,
        Command::CoordBootstrap { storage, cell_id, force, coord } => {
            let (s, e) = (parse_uri(&storage)?, coord.to_etcd_config(&cell_id)); let r = bootstrap_etcd_from_object_store(&s, &e, force).await?;
            println!("{}", serde_json::to_string_pretty(&r)?);
        }
        Command::BenchInproc { storage, rows, iters } => { run_inproc_bench(&storage, rows, iters).await?; }
    }
    Ok(())
}

fn validate_datanode_args(a: &DataNodeArgs) -> Result<()> {
    if a.managed_cluster.is_some() {
        ensure!(
            a.storage.is_none() && a.shards.is_none() && a.wal_voters.is_empty() && !a.replicated_wal,
            "data-node --managed-cluster cannot be combined with --storage, --shards, --wal-voters, or --replicated-wal"
        );
        ensure!(a.node_id.as_deref().is_some_and(|s| !s.trim().is_empty()), "data-node --managed-cluster requires --node-id");
        ensure!(a.coord.supports_managed(), "data-node --managed-cluster requires etcd Full (--etcd-endpoints, --etcd-mode=full)");
    }
    Ok(())
}

fn validate_router_args(a: &RouterArgs) -> Result<()> {
    if a.managed_cluster.is_some() {
        ensure!(
            a.primary.is_none() && a.replicas.is_empty() && a.cell_id.is_none() && a.ha_storage.is_none() && a.topology_storage.is_none(),
            "router --managed-cluster cannot be combined with --primary, --replicas, --cell-id, --ha-storage, or --topology-storage"
        );
        ensure!(a.coord.supports_managed(), "router --managed-cluster requires etcd Full (--etcd-endpoints, --etcd-mode=full)");
    } else {
        ensure!(a.primary.as_deref().is_some_and(|s| !s.trim().is_empty()), "router requires --primary unless --managed-cluster is set");
    }
    Ok(())
}

async fn run_cluster_cmd(cmd: ClusterCmd) -> Result<()> {
    match cmd {
        ClusterCmd::ValidateNative { file } => {
            let manifest = simpledb_common::native::ClusterSpec::parse(&std::fs::read(file)?)?;
            println!("{}", serde_json::to_string_pretty(&manifest.summary())?);
        }
        ClusterCmd::Validate { file } => {
            let spec = ManagedClusterSpec::from_json_file(&file)?;
            let out = serde_json::json!({
                "valid": true,
                "cluster_id": spec.cluster_id,
                "default_cell": spec.default_cell,
                "wal_mode": spec.wal_durability.mode,
                "dr_mode": spec.dr.mode,
                "digest": spec.canonical_digest(),
                "node_count": spec.nodes.len(),
                "stream_count": spec.streams.len(),
            });
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        ClusterCmd::Apply { file, expected_revision, adopt_existing, coord } => {
            ensure!(coord.supports_managed(), "cluster apply requires etcd Full (--etcd-endpoints, --etcd-mode=full)");
            let spec = ManagedClusterSpec::from_json_file(&file)?;
            let ec = coord.to_etcd_config("_global");
            let cat = EtcdGlobalCatalog::connect(&ec).await?;
            if adopt_existing {
                let rev = cat.adopt_managed_storage(&spec, expected_revision, &ec).await?;
                println!("{}", serde_json::json!({"cluster_id": spec.cluster_id, "mod_revision": rev, "adopted": true}));
                return Ok(());
            }
            let (persisted, mod_rev, changed) = cat.apply_ha_spec(&spec, expected_revision).await?;
            if persisted.spec.dr.mode != simpledb_common::dr::DrMode::Off
                && let Some(id) = cat.read_managed_binding_identity().await?
            {
                let dr_cfg = simpledb_common::dr::resolve_dr_root(&persisted.spec)?;
                let dr_store = simpledb_storage::ObjectStoreClient::new(&dr_cfg)?;
                let dr_meta = simpledb_catalog::dr_meta::DrMetaStore::new(dr_store, persisted.spec.dr.mode);
                let ns = format!("{}/_global", ec.prefix.trim_end_matches('/'));
                dr_meta.init_generation_1(&persisted.spec, id.cluster_uuid, Some(id.etcd_cluster_id), &ns, id.streams).await?;
            }
            let out = serde_json::json!({
                "cluster_id": persisted.spec.cluster_id,
                "generation": persisted.generation,
                "mod_revision": mod_rev,
                "digest": persisted.digest,
                "changed": changed,
            });
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        ClusterCmd::Status { managed_cluster, format, coord } => {
            ensure!(coord.supports_managed(), "cluster status requires etcd Full (--etcd-endpoints, --etcd-mode=full)");
            let base_ec = coord.to_etcd_config("_global");
            let cat = EtcdGlobalCatalog::connect(&base_ec).await?;
            let client = simpledb_server::tls::build_http_client(None, 4, 2)?;
            let out = simpledb_router::ha_controller::cluster_status(&cat,&client).await?;
            ensure!(out["cluster_id"] == managed_cluster, "etcd cluster ID does not match --managed-cluster '{managed_cluster}'");
            if format.eq_ignore_ascii_case("text") {
                println!(
                    "cluster={} gen={} wal_mode={} serving={} redundancy_restored={} balanced={} live_nodes={}",
                    managed_cluster, out["generation"], out["wal_mode"], out["serving"], out["redundancy_restored"],
                    out["balanced"], out["live_nodes"].as_array().map_or(0, Vec::len)
                );
                for sv in out["streams"].as_array().into_iter().flatten() {
                    println!(
                        "  ls={} leader={} term={} preferred={} serving={} redundant={} balanced={} issues={}",
                        sv["ls_id"], sv["leader_node_id"], sv["term"], sv["preferred_primary"], sv["serving"], sv["redundancy_restored"], sv["balanced"], sv["issues"]
                    );
                }
            } else {
                println!("{}", serde_json::to_string_pretty(&out)?);
            }
        }
        ClusterCmd::Handoff { managed_cluster, ls, to, max_wait_ms, admin_token, coord } => {
            ensure!(coord.supports_managed(), "cluster handoff requires etcd Full (--etcd-endpoints, --etcd-mode=full)");
            let base_ec = coord.to_etcd_config("_global");
            let cat = EtcdGlobalCatalog::connect(&base_ec).await?;
            let snap = cat.managed_snapshot().await?;
            let persisted = &snap.persisted;
            ensure!(persisted.spec.cluster_id == managed_cluster, "etcd spec cluster_id '{}' does not match '{managed_cluster}'", persisted.spec.cluster_id);
            let to_node = persisted.spec.node(&to).ok_or_else(|| anyhow::anyhow!("target node '{to}' not declared in cluster"))?;
            let leader = snap.leaders.get(&ls).ok_or_else(|| anyhow::anyhow!("stream '{ls}' currently has no published primary"))?;
            ensure!(snap.placements[&ls].is_eligible_member(&to), "target is not an eligible member of '{ls}'");
            ensure!(leader.leader_id != to, "stream '{ls}' is already led by '{to}'");
            let from_node = persisted.spec.node(&leader.leader_id).ok_or_else(|| anyhow::anyhow!("current leader '{}' not in cluster spec", leader.leader_id))?;
            let cli = simpledb_server::tls::build_http_client(None, 4, 5)?;
            let url = format!("{}/v1/datanode/shards/{ls}/handoff", from_node.origin.trim_end_matches('/'));
            let mut req = cli.post(&url).timeout(std::time::Duration::from_secs(35)).json(&serde_json::json!({
                "source_term": leader.term, "placement_version": snap.placements[&ls].placement_version,
                "target_node_id": to,
                "target_url": derive_ls_url(&to_node.origin, &ls),
                "max_wait_ms": max_wait_ms,
            }));
            if let Some(ref tok) = admin_token { req = req.bearer_auth(tok); }
            let resp = req.send().await?;
            let status = resp.status();
            let text = resp.text().await?;
            ensure!(status.is_success(), "controlled handoff failed ({status}): {text}");
            let confirmed:serde_json::Value = serde_json::from_str(&text)?;
            ensure!(confirmed["handed_off_to"] == to && confirmed["new_term"].as_u64().is_some_and(|term| term > leader.term),
                "handoff returned without a verified target term");
            println!("{text}");
        }
        ClusterCmd::Recovery { cmd } => {
            run_recovery_cmd(cmd).await?;
        }
    }
    Ok(())
}

async fn run_recovery_cmd(cmd: RecoveryCmd) -> Result<()> {
    use simpledb_catalog::dr_meta::DrRecoveryEngine;
    use simpledb_common::config::{EtcdConfig, EtcdCoordMode, ObjectStoreConfig};
    use simpledb_storage::ObjectStoreClient;
    let open_dr = |uri: &str| -> Result<ObjectStoreClient> {
        let cfg = ObjectStoreConfig::from_uri(uri).map_err(|e| anyhow::anyhow!("invalid --root: {e}"))?;
        Ok(ObjectStoreClient::new(&cfg)?)
    };
    let mk_etcd = |eps: Vec<String>, prefix: String| EtcdConfig {
        endpoints: eps,
        prefix,
        cell_id: "_global".into(),
        mode: EtcdCoordMode::Full,
        ..EtcdConfig::default()
    };
    match cmd {
        RecoveryCmd::Status { root } => {
            let rep = DrRecoveryEngine::status(open_dr(&root)?).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        RecoveryCmd::Verify { root, data_root, full } => {
            let rep = DrRecoveryEngine::verify(open_dr(&root)?, &data_root, full).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        RecoveryCmd::Plan { root, data_root, target_etcd, etcd_prefix } => {
            let rep = DrRecoveryEngine::plan(open_dr(&root)?, &data_root, &mk_etcd(target_etcd, etcd_prefix)).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        RecoveryCmd::Restore { root, data_root, target_etcd, etcd_prefix, job, plan, force, activate } => {
            let rep = DrRecoveryEngine::restore(
                open_dr(&root)?, &data_root, &mk_etcd(target_etcd, etcd_prefix), &job, plan.as_deref(), force, activate,
            ).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        RecoveryCmd::Resume { root, data_root, target_etcd, etcd_prefix, job, activate } => {
            let rep = DrRecoveryEngine::restore(
                open_dr(&root)?, &data_root, &mk_etcd(target_etcd, etcd_prefix), &job, None, false, activate,
            ).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
        RecoveryCmd::Activate { root, job } => {
            let rep = DrRecoveryEngine::activate_ready_generation(open_dr(&root)?, &job).await?;
            println!("{}", serde_json::to_string_pretty(&rep)?);
        }
    }
    Ok(())
}

async fn start_managed_node(a: DataNodeArgs, bg_runtime: Option<tokio::runtime::Handle>, listener: tokio::net::TcpListener) -> Result<server_cmd::ManagedNode> {
    let cluster_id = a.managed_cluster.expect("validated managed cluster");
    let node_id = a.node_id.expect("validated node_id");
    let mut base_ec = a.coord.to_etcd_config("_global");
    let cat = EtcdGlobalCatalog::connect(&base_ec).await?;
    let (persisted, _) = cat.get_ha_spec_with_rev().await?.ok_or_else(|| anyhow::anyhow!("managed cluster spec not found in etcd (_global/ha/spec); run `simpledb cluster apply` first"))?;
    ensure!(persisted.spec.cluster_id == cluster_id, "etcd spec cluster_id '{}' does not match --managed-cluster '{cluster_id}'", persisted.spec.cluster_id);
    let voter_tls = merge_ctls(None, &a.voter_tls.tls_ca, &a.voter_tls.tls_client_cert, &a.voter_tls.tls_client_key);
    let registration = managed_node::Registration::start(cat.clone(), &persisted, &node_id).await?;
    base_ec.managed = Some(registration.session.clone());
    let opening = async {
        let binding_id = cat.read_managed_binding_identity().await?;
        let mut mounts = build_managed_datanode_mounts(&persisted.spec, &node_id, &base_ec, voter_tls.clone(), TxnConfig::default(), ServerOptions::default())?;
        if let Some(ref bid) = binding_id {
            attach_managed_dr_to_mounts(&mut mounts, &persisted.spec, bid.generation, &bid.streams)?;
        }
        let opts = DataNodeOptions {
            node_id: node_id.clone(),
            managed_cluster: Some(cluster_id.clone()),
            memory_limit_bytes: a.memory_limit_bytes,
            cache_dir: a.cache_dir,
            l2_cache_bytes: a.l2_cache_bytes,
            auth_cfg: AuthConfig { auth_enabled: a.auth_enabled, admin_token: a.admin_token },
            base_txn_cfg: TxnConfig::default(),
            tls: a.tls.to_config()?,
            bg_runtime,
        };
        Ok::<_, anyhow::Error>((simpledb_server::datanode::start_datanode_on(listener, mounts, opts).await?, binding_id))
    }.await;
    let (dn, binding_id) = match opening {
        Ok(dn) => dn,
        Err(e) => {
            registration.close().await;
            return Err(e);
        }
    };
    // M2.1: Reconcile dynamic placement updates (`temp_members` Learner mount, `eligible_temp_members`
    // auto-promote upgrade, and safe temporary member unmount once permanent redundancy returns).
    let (rec_cat, rec_dn, rec_nid, rec_spec, rec_ec, rec_vtls, rec_url, rec_bid) = (
        cat.clone(), dn.state.clone(), node_id.clone(), persisted.spec.clone(), base_ec.clone(), voter_tls, dn.url(), binding_id,
    );
    let (rec_tx, mut rec_rx) = tokio::sync::watch::channel(false);
    let rec_handle = tokio::spawn(async move {
        let mut tk = tokio::time::interval(std::time::Duration::from_secs(1));
        loop {
            tokio::select! {
                biased;
                _ = rec_rx.changed() => break,
                _ = tk.tick() => {}
            }
            if *rec_rx.borrow() { break; }
            let Ok(placements) = rec_cat.list_ha_placements().await else { continue };
            let Some(my_node) = rec_spec.node(&rec_nid) else { continue };
            for pl in placements {
                let assigned = pl.is_assigned_member(&rec_nid);
                let eligible = pl.is_eligible_member(&rec_nid);
                if assigned {
                    if let Some(host) = rec_dn.resolve_ls(Some(&pl.ls_id)) {
                        if eligible {
                            let ha = HaConfig {
                                enabled: true, node_id: rec_nid.clone(),
                                advertise_url: Some(derive_ls_url(&my_node.origin, &pl.ls_id)),
                                lease_ttl_ms: rec_spec.ha.lease_ttl_ms,
                                preferred_wait_ms: if pl.preferred_primary == rec_nid { 0 } else { rec_spec.ha.preferred_wait_ms },
                                auto_promote: true, router_url: None, router_admin_token: None,
                            };
                            let _ = host.enable_auto_promote(ha, derive_ls_url(&my_node.origin, &pl.ls_id)).await;
                        }
                    } else if !rec_dn.failed_mounts.contains_key(&pl.ls_id)
                        && let Ok(mut cfg) = build_single_managed_mount(
                        &rec_spec, &pl.ls_id, &rec_nid, eligible, &rec_ec, rec_vtls.clone(), TxnConfig::default(), ServerOptions::default(),
                    ) {
                        if let Some(ref bid) = rec_bid
                            && let Err(e) = attach_managed_dr_to_mounts(std::slice::from_mut(&mut cfg), &rec_spec, bid.generation, &bid.streams)
                        {
                            tracing::warn!(ls_id = %pl.ls_id, error = %e, "cannot bind managed DR on temporary member");
                            continue;
                        }
                        if let Err(e) = rec_dn.mount_ls(cfg, &rec_url).await {
                            tracing::warn!(ls_id = %pl.ls_id, error = %e, "M2.1 dynamic placement mount failed");
                        }
                    }
                } else if let Some(host) = rec_dn.resolve_ls(Some(&pl.ls_id))
                    && host.role() != simpledb_common::NodeRole::Primary
                {
                    let _ = rec_dn.unmount_ls(&pl.ls_id).await;
                }
            }
        }
    });
    let u = dn.url();
    tracing::info!(
        "SimpleDB Managed Multi-LS DataNode '{}' (cluster='{}', wal_mode={:?}) listening on {u} ({} mounted, {} pending retry)",
        dn.state.node_id, cluster_id, persisted.spec.wal_durability.mode, dn.state.shards.len(), dn.state.failed_mounts.len()
    );
    Ok(server_cmd::ManagedNode { dn, registration, rec_tx, rec_handle })
}

async fn run_datanode_cmd(a: DataNodeArgs, bg_runtime: Option<tokio::runtime::Handle>) -> Result<()> {
    validate_datanode_args(&a)?;
    if a.managed_cluster.is_some() {
        let listener = tokio::net::TcpListener::bind(a.listen).await?;
        let node = start_managed_node(a, bg_runtime, listener).await?;
        shutdown_signal().await;
        node.shutdown().await;
        return Ok(());
    }
    let storage_uri = a.storage.unwrap_or_else(|| "memory://".into());
    let shards = a.shards.unwrap_or_else(|| vec!["ls-0".into()]);
    let base_obj = parse_uri(&storage_uri)?;
    let voter_eps: Option<[String; 3]> = if a.wal_voters.is_empty() { None } else {
        ensure!(a.wal_voters.len() == 3, "--wal-voters requires exactly 3 comma-separated voter endpoints");
        Some([a.wal_voters[0].clone(), a.wal_voters[1].clone(), a.wal_voters[2].clone()])
    };
    let voter_tls = merge_ctls(None, &a.voter_tls.tls_ca, &a.voter_tls.tls_client_cert, &a.voter_tls.tls_client_key).unwrap_or_default();
    let mut mounts = Vec::with_capacity(shards.len());
    for ls_id in &shards {
        let obj = base_obj.with_sub_prefix(ls_id);
        if let Osc::LocalFs { ref root } = obj { std::fs::create_dir_all(root)?; }
        let wal_voters = voter_eps.as_ref().map(|eps| simpledb_common::config::WalVoters {
            endpoints: eps.clone(), tls: voter_tls.clone(), ls_id: Some(ls_id.clone()),
        });
        let coordinator = a.coord.to_coordinator(ls_id);
        mounts.push(LsMountConfig {
            ls_id: ls_id.clone(), role: simpledb_common::NodeRole::Primary,
            storage: StorageConfig { object_store: obj, replicated_wal: a.replicated_wal, wal_voters, coordinator, ..StorageConfig::default() },
            primary_url: None, txn: TxnConfig::default(), opts: ServerOptions::default(),
        });
    }
    let opts = DataNodeOptions {
        node_id: a.node_id.unwrap_or_else(|| simpledb_common::short_id("dn-", 8)), managed_cluster: None,
        memory_limit_bytes: a.memory_limit_bytes, cache_dir: a.cache_dir, l2_cache_bytes: a.l2_cache_bytes,
        auth_cfg: AuthConfig { auth_enabled: a.auth_enabled, admin_token: a.admin_token }, base_txn_cfg: TxnConfig::default(),
        tls: a.tls.to_config()?, bg_runtime,
    };
    let dn = start_datanode(a.listen, mounts, opts).await?;
    let u = dn.url();
    run_served(
        format!("SimpleDB Multi-LS DataNode '{}' listening on {u} ({} shards mounted)", dn.state.node_id, dn.state.shards.len()),
        dn.shutdown(),
    ).await;
    Ok(())
}

fn distributed_config(a: &RouterArgs) -> Option<DistributedConfig> {
    let tso_mode = match a.tso_endpoint.clone() { Some(ep) => TsoMode::Remote { endpoints: vec![ep] }, None => TsoMode::Embedded };
    a.distributed.then(|| DistributedConfig {
        enabled: true, async_commit: a.async_commit, rebalance_interval_secs: a.rebalance_interval_secs, auto_split_threshold_bytes: a.auto_split_bytes, pitr_retention_secs: a.pitr_retention_secs,
        tso_mode, internal_auth_token: a.admin_token.clone(),..Default::default()
    })
}

async fn managed_router_options(a: RouterArgs) -> Result<RouterOptions> {
    let mut distributed = distributed_config(&a);
    let cluster_id = a.managed_cluster.expect("validated managed cluster");
    let base_ec = a.coord.to_etcd_config("_global");
    let cat = EtcdGlobalCatalog::connect(&base_ec).await?;
    let (persisted, _) = cat.get_ha_spec_with_rev().await?.ok_or_else(|| anyhow::anyhow!("managed cluster spec not found in etcd (_global/ha/spec); run `simpledb cluster apply` first"))?;
    ensure!(persisted.spec.cluster_id == cluster_id, "etcd spec cluster_id '{}' does not match --managed-cluster '{cluster_id}'", persisted.spec.cluster_id);
    if persisted.spec.dr.mode == simpledb_common::dr::DrMode::Strict && let Some(d) = &mut distributed {
        d.dr_strict = true;
        d.async_commit = false;
    }
    let default_cell = persisted.spec.default_cell.clone();
    let mut ha_ec = base_ec.clone();
    ha_ec.cell_id = default_cell.clone();
    ha_ec.mode = EtcdCoordMode::Full;
    Ok(RouterOptions {
        tls: a.tls.to_config()?, upstream_tls: a.upstream_tls.to_config(), admin_token: a.admin_token, auth_enabled: a.auth_enabled,
        ha_storage: None, ha_coordinator: Some(CoordCfg::Etcd(ha_ec)), topology_storage: None,
        default_cell_id: Some(default_cell.clone()),
        otel: merge_otel(a.otlp_traces_endpoint.as_ref(), "simpledb-router", None),
        distributed, advertise_url: a.advertise_url, managed_cluster: Some(persisted.spec.clone()),
    })
}

async fn run_router(a: RouterArgs) -> Result<()> {
    validate_router_args(&a)?;
    if a.managed_cluster.is_some() {
        let listen = a.listen;
        let opts = managed_router_options(a).await?;
        let rt = start_router_node_with_options(listen, String::new(), vec![], opts).await?;
        run_served(format!("SimpleDB Managed Router listening on {}", rt.url()), rt.shutdown()).await;
        return Ok(());
    }
    let distributed = distributed_config(&a);
    let cell_id = a.cell_id.unwrap_or_else(|| "default".into());
    let primary = a.primary.expect("validated primary");
    let ha_storage = a.ha_storage.as_deref().map(parse_uri).transpose()?;
    let topology_storage = a.topology_storage.as_deref().map(parse_uri).transpose()?;
    let ha_coordinator = if a.coord.is_etcd() { Some(CoordCfg::Etcd(a.coord.to_etcd_config(&cell_id))) } else { ha_storage.as_ref().map(|_| CoordCfg::ObjectStore) };
    let opts = RouterOptions {
        tls: a.tls.to_config()?, upstream_tls: a.upstream_tls.to_config(), admin_token: a.admin_token, auth_enabled: a.auth_enabled,
        ha_storage, ha_coordinator, topology_storage, default_cell_id: Some(cell_id),
        otel: merge_otel(a.otlp_traces_endpoint.as_ref(), "simpledb-router", None), distributed, advertise_url: a.advertise_url,
        managed_cluster: None,
    }; let reps = a.replicas.clone();
    let rt = start_router_node_with_options(a.listen, primary.clone(), reps, opts).await?; let u = rt.url();
    let msg = format!("SimpleDB Router listening on {u} (primary={primary}, replicas={:?}, ui={u}/ui)", a.replicas);
    run_served(msg, rt.shutdown()).await; Ok(())
}

async fn run_tso(a: TsoArgs) -> Result<()> {
    use axum::extract::{DefaultBodyLimit, State};
    use axum::http::{HeaderMap, StatusCode};
    use axum::{Json, Router, routing::{get, post}};
    use simpledb_common::{DbError, const_time_eq, timestamp::GlobalTs};
    use simpledb_server::internal_dist::INTERNAL_HDR_TOKEN;
    use simpledb_server::protocol::{ApiError, extract_bearer_token, header_str};
    use simpledb_tso::{EtcdTsoBackend, MemoryTsoBackend, TsoAdvanceRequest, TsoAllocRequest, TsoAllocResponse, TsoServer, TsoWindowBackend};
    use std::sync::Arc;
    type TsoSt = (Arc<TsoServer>, Option<String>);
    fns! {
        fn auth(tok: &Option<String>, h: &HeaderMap) -> Result<(), ApiError> => { let Some(exp) = tok.as_deref() else { return Ok(()) }; if exp.is_empty() { return Err(ApiError(DbError::Unauthorized("TSO disabled: empty admin_token".into()))); } let g = header_str(h, INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(h)); if g.is_some_and(|v| const_time_eq(v.as_bytes(), exp.as_bytes())) { Ok(()) } else { Err(ApiError(DbError::Unauthorized("invalid internal TSO auth token".into()))) } };
        async fn h_health(State((s, _)): State<TsoSt>) -> (StatusCode, Json<serde_json::Value>) => if s.is_fenced() { (StatusCode::SERVICE_UNAVAILABLE, Json(serde_json::json!({ "status": "fenced" }))) } else { (StatusCode::OK, Json(serde_json::json!({ "status": "ok" }))) };
        async fn h_alloc(State((s, t)): State<TsoSt>, h: HeaderMap, Json(r): Json<TsoAllocRequest>) -> Result<Json<TsoAllocResponse>, ApiError> => { auth(&t, &h)?; let (first, count) = s.allocate_batch(r.count).await.map_err(ApiError)?; Ok(Json(TsoAllocResponse { first_ts: first.as_u64(), count })) };
        async fn h_adv(State((s, t)): State<TsoSt>, h: HeaderMap, Json(r): Json<TsoAdvanceRequest>) -> Result<StatusCode, ApiError> => { auth(&t, &h)?; s.advance_durable(GlobalTs(r.min_ts)).await.map_err(ApiError)?; Ok(StatusCode::OK) };
    }
    let listener = tokio::net::TcpListener::bind(a.listen).await?; let (local, use_etcd) = (listener.local_addr()?, a.coord.is_etcd());
    let bound = if let Some(u) = a.advertise_url.filter(|u| !u.trim().is_empty()) { u.trim_end_matches('/').into() } else {
        ensure!(!(use_etcd && local.ip().is_unspecified()), "TSO listening on unspecified address '{local}' with etcd requires --advertise-url");
        format!("http://{local}")
    };
    let backend: Arc<dyn TsoWindowBackend> = if use_etcd { EtcdTsoBackend::connect(&a.coord.to_etcd_config("_global"), &bound, 6).await? } else { MemoryTsoBackend::new(0) };
    let srv = TsoServer::start(backend, a.window_ms).await?; let auth_en = a.admin_token.is_some();
    let grpc_tso = simpledb_server::grpc::build_standalone_tso_grpc_router(srv.clone(), a.admin_token.clone(), auth_en); let app = Router::new()
        .route("/v1/health", get(h_health)).route("/v1/ready", get(h_health))
        .route("/internal/tso/alloc", post(h_alloc)).route("/internal/tso/advance", post(h_adv))
        .layer(DefaultBodyLimit::max(64 * 1024)).with_state((srv.clone(), a.admin_token));
    tracing::info!("SimpleDB TSO Leader listening on {bound} (window_ms={})", a.window_ms); let (sd_tx, sd_rx) = tokio::sync::watch::channel(false);
    let mut serve_h = tokio::spawn(simpledb_server::tls::serve_axum_and_grpc_with_optional_tls(listener, app, Some(grpc_tso), None, sd_rx));
    // R6-D5: Exit non-zero if etcd leadership is fenced so supervisors can restart/re-elect.
    let wait_fenced = async {
        if !use_etcd { std::future::pending::<()>().await; }
        let mut iv = tokio::time::interval(std::time::Duration::from_millis(250)); loop { iv.tick().await; if srv.is_fenced() { break; } }
    }; let mut fenced_exit = false; tokio::select! {
        _ = &mut serve_h => {}
        _ = wait_fenced => {
            fenced_exit = true; tracing::error!("SimpleDB TSO Leader fenced; shutting down for supervisor restart");
            let _ = sd_tx.send(true); if tokio::time::timeout(std::time::Duration::from_secs(2), &mut serve_h).await.is_err() { serve_h.abort(); }
        }
        _ = shutdown_signal() => {
            let _ = sd_tx.send(true); if tokio::time::timeout(std::time::Duration::from_secs(2), &mut serve_h).await.is_err() { serve_h.abort(); }
        }
    }
    srv.shutdown(); if fenced_exit { anyhow::bail!("TSO leader fenced"); }
    Ok(())
}

async fn run_standalone(a: StandaloneArgs) -> Result<()> {
    let scfg = storage_cfg(&a.storage, a.group_commit_ms)?; validate_standalone_storage(&scfg, a.replicas)?; let nopts = ServerOptions {
        diagnostics: DiagnosticsConfig { slow_query_threshold_ms: a.slow_query_ms,..Default::default() },..Default::default()
    }; let acfg = AuthConfig { auth_enabled: a.auth_enabled, admin_token: a.admin_token.clone() }; let addr: SocketAddr = "127.0.0.1:0".parse()?;
    let primary = start_primary_node_with_options(addr, "default", scfg.clone(), TxnConfig::default(), acfg.clone(), nopts.clone()).await?;
    let mut reps = Vec::with_capacity(a.replicas); let started: Result<_> = async {
        let mut rurls = Vec::with_capacity(a.replicas); for _ in 0..a.replicas {
            let r = start_replica_node_with_options(
                addr, "default", scfg.clone(), TxnConfig::default(), acfg.clone(), Some(primary.url()), nopts.clone(),
            ).await?; rurls.push(r.url()); reps.push(r);
        }
        let ropts = RouterOptions { tls: a.tls.to_config()?, admin_token: a.admin_token, auth_enabled: a.auth_enabled,..Default::default() };
        Ok(start_router_node_with_options(a.listen, primary.url(), rurls, ropts).await?)
    }.await; let router = match started { Ok(rt) => rt, Err(e) => { shutdown_nodes(reps, primary).await; return Err(e); } };
    let (u, uri) = (router.url(), simpledb_common::config::redact_storage_uri(&a.storage));
    let msg = format!("SimpleDB Standalone ready at {u} (1 Primary + {} Replicas, storage={uri}, ui={u}/ui)", a.replicas);
    run_served(msg, async { router.shutdown().await; shutdown_nodes(reps, primary).await; }).await; Ok(())
}

async fn run_inproc_bench(storage: &str, rows: usize, iters: usize) -> Result<()> {
    let (rows, iters) = (rows.max(1), iters.max(1)); let scfg = storage_cfg(storage, 2)?;
    let node = start_primary_node("127.0.0.1:0".parse()?, "bench", scfg, TxnConfig::default(), AuthConfig::default()).await?;
    let (sql, t) = (node.state.sql(), TenantContext::default_tenant()); let opt = |dur| QueryRequestOpts { durability: dur,..Default::default() };
    for ddl in [
        "CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64), cnt BIGINT)", "CREATE TABLE ev (id BIGINT PRIMARY KEY, payload JSON NOT NULL)",
        "CREATE INDEX idx_ev ON ev (payload) USING INVERTED",
    ] { sql.execute(&t, opt(Dur::Sync), ddl, &[]).await?; }
    let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"]; for i in 1..=rows {
        let id = Datum::Int64(i as i64);
        let j = format!(r#"{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}"#, cities[i % 5], (i % 100) + 1);
        let q1 = "INSERT INTO kv (id, val, cnt) VALUES (?, ?, 0)"; let q2 = "INSERT INTO ev (id, payload) VALUES (?, ?)";
        sql.execute(&t, opt(Dur::Async), q1, &[id.clone(), Datum::String(format!("v{i}"))]).await?;
        sql.execute(&t, opt(Dur::Async), q2, &[id, Datum::String(j)]).await?;
    }
    let sel = "SELECT id, val, cnt FROM kv WHERE id = ?"; let _ = sql.execute(&t, opt(Dur::Sync), sel, &[Datum::Int64(1)]).await?;
    let id_fn = |i| Datum::Int64(((i % rows) + 1) as i64); let dt_sel = bench_loop(&sql, &t, iters, Dur::Sync, sel, id_fn).await?;
    sql.storage().compact_now(0).await?; bench_loop(&sql, &t, rows, Dur::Sync, sel, |i| { Datum::Int64((i + 1) as i64) })
    .await?; let dt_sst = bench_loop(&sql, &t, iters, Dur::Sync, sel, id_fn).await?;
    let sub = (iters / 4).max(1); let jq = concat!("SELECT id, payload->>'$.user.city' FROM ev ", "WHERE payload->>'$.user.city' = ? LIMIT 10");
    let dt_json = bench_loop(&sql, &t, sub, Dur::Sync, jq, |i| { Datum::String(cities[i % 5].into()) }).await?;
    let uq = "UPDATE kv SET cnt = cnt + 1 WHERE id = ?"; let dt_upd = bench_loop(&sql, &t, sub, Dur::Async, uq, id_fn).await?;
    println!("=== SimpleDB In-Process Micro-Bench (storage={storage}, rows={rows}) ==="); for (lbl, n, s) in [
        ("Point SELECT (MemTable):", iters, dt_sel), ("Point SELECT (SST):", iters, dt_sst),
        ("JSON Inverted LIMIT 10:", sub, dt_json), ("Point UPDATE (Async):", sub, dt_upd),
    ] { println!("{lbl:<25}{:.0} ops/s ({:.2} us/op)", n as f64 / s, s * 1e6 / n as f64); }
    node.shutdown().await; Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn test_v20_standalone_memory_replicas_validation() {
        let mem = storage_cfg("memory://", 5).unwrap(); assert!(validate_standalone_storage(&mem, 2).is_err());
        assert!(validate_standalone_storage(&mem, 0).is_ok());
        assert!(validate_standalone_storage(&storage_cfg("file:///tmp/simpledb_v20_test", 5).unwrap(), 2).is_ok());
    }
    #[test]
    fn test_v20_ha_cli_flags_preserve_file_ha_config() {
        let dir = std::env::temp_dir().join(format!("smdb_v20_cfg_{}", uuid::Uuid::new_v4())); std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("node.json");
        std::fs::write(&cfg_path, serde_json::json!({ "cell_id": "cell-x", "ha": { "enabled": false, "node_id": "file-node-1", "advertise_url": "http://10.0.0.1:8080", "lease_ttl_ms": 9500, "auto_promote": false, "router_url": "http://10.0.0.9:8000", "router_admin_token": "file-router-tok" } }).to_string()).unwrap();
        let cli = Cli::try_parse_from(["simpledb", "primary", "--config", cfg_path.to_str().unwrap(), "--ha-enabled", "--auto-promote"]).unwrap();
        let Command::Primary { common, .. } = cli.command else { panic!("expected Primary") }; let (_, _, _, _, opts) = common
            .resolve(None, None, None, "simpledb-primary").unwrap();
        let ha = opts.ha.expect("merged HaConfig must be present");
        assert!(ha.enabled && ha.auto_promote && ha.node_id == "file-node-1" && ha.lease_ttl_ms == 9500);
        assert_eq!(ha.advertise_url.as_deref(), Some("http://10.0.0.1:8080")); assert_eq!(ha.router_url.as_deref(), Some("http://10.0.0.9:8000"));
        assert_eq!(ha.router_admin_token.as_deref(), Some("file-router-tok")); let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn test_v20_pitr_etcd_endpoints_enables_etcd_coordinator() {
        let cli = Cli::try_parse_from([
            "simpledb", "pitr", "--source", "/tmp/s", "--target", "/tmp/t", "--to-lsn", "10", "--etcd-endpoints", "http://127.0.0.1:2379",
        ]).unwrap(); let Command::Pitr(a) = cli.command else { panic!("expected Pitr") };
        assert!(matches!(a.coord.to_coordinator(&a.cell_id), CoordCfg::Etcd(ec) if ec.endpoints == vec!["http://127.0.0.1:2379".to_string()]));
    }
    #[test]
    fn r2_coord_args_cell_id_override_in_merge_etcd() {
        let base = CoordCfg::Etcd(EtcdConfig { cell_id: "old-cell".into(), endpoints: vec!["http://127.0.0.1:2379".into()],..Default::default() });
        let cli = Cli::try_parse_from(["simpledb", "primary", "--cell-id", "new-cell", "--etcd-prefix", "/smdb"]).unwrap();
        let Command::Primary { common, .. } = cli.command else { panic!("expected Primary"); };
        let merged = common.coord.merge_into("new-cell", base.clone());
        assert!(matches!(merged, CoordCfg::Etcd(ec) if ec.cell_id == "new-cell" && ec.prefix == "/smdb"));
        // Even without extra etcd flags, `--cell-id` must still override config-file EtcdConfig.cell_id.
        let cli2 = Cli::try_parse_from(["simpledb", "primary", "--cell-id", "cell-override"]).unwrap();
        let Command::Primary { common: c2, .. } = cli2.command else { panic!("expected Primary"); };
        let merged2 = c2.coord.merge_into("cell-override", base); assert!(matches!(merged2, CoordCfg::Etcd(ec) if ec.cell_id == "cell-override"));
    }
    #[test]
    fn r5_d7_router_async_commit_cli_flag_accepts_false_and_true() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(args).unwrap_or_else(|e| panic!("failed for {args:?}: {e}"));
            let Command::Router(r) = cli.command else { panic!("expected Router") }; r.async_commit
        }; assert!(parse(&["simpledb", "router", "--primary", "http://127.0.0.1:8080", "--distributed"]));
        assert!(parse(&["simpledb", "router", "--primary", "http://127.0.0.1:8080", "--distributed", "--async-commit"]));
        assert!(!parse(&["simpledb", "router", "--primary", "http://127.0.0.1:8080", "--distributed", "--async-commit=false"]));
        assert!(!parse(&["simpledb", "router", "--primary", "http://127.0.0.1:8080", "--distributed", "--async-commit", "false"]));
    }
    #[test]
    fn m1_cli_managed_cluster_mutual_exclusion_and_subcommands() {
        // DataNode managed-cluster valid vs conflicting flags
        let ok_dn = Cli::try_parse_from([
            "simpledb", "data-node", "--managed-cluster", "prod", "--node-id", "dn-0",
            "--etcd-endpoints", "http://127.0.0.1:2379",
        ]).unwrap();
        let Command::DataNode(dn) = ok_dn.command else { panic!("expected DataNode") };
        validate_datanode_args(&dn).unwrap();
        let mut incompatible = dn;
        incompatible.coord.etcd_mode = Some(EtcdModeArg::LeaseOnly);
        assert!(validate_datanode_args(&incompatible).is_err());
        incompatible.coord.etcd_mode = None;
        incompatible.coord.coord_backend = Some(CoordBackendArg::ObjectStore);
        assert!(validate_datanode_args(&incompatible).is_err());

        let bad_dn = Cli::try_parse_from([
            "simpledb", "data-node", "--managed-cluster", "prod", "--node-id", "dn-0",
            "--etcd-endpoints", "http://127.0.0.1:2379", "--shards", "ls-0",
        ]).unwrap();
        let Command::DataNode(dn_bad) = bad_dn.command else { panic!("expected DataNode") };
        assert!(validate_datanode_args(&dn_bad).is_err());

        // Router managed-cluster valid vs conflicting --primary
        let ok_rt = Cli::try_parse_from([
            "simpledb", "router", "--managed-cluster", "prod", "--etcd-endpoints", "http://127.0.0.1:2379",
        ]).unwrap();
        let Command::Router(rt) = ok_rt.command else { panic!("expected Router") };
        validate_router_args(&rt).unwrap();

        let bad_rt = Cli::try_parse_from([
            "simpledb", "router", "--managed-cluster", "prod", "--primary", "http://127.0.0.1:8080",
            "--etcd-endpoints", "http://127.0.0.1:2379",
        ]).unwrap();
        let Command::Router(rt_bad) = bad_rt.command else { panic!("expected Router") };
        assert!(validate_router_args(&rt_bad).is_err());

        // Legacy router still requires --primary
        let missing_primary = Cli::try_parse_from(["simpledb", "router"]).unwrap();
        let Command::Router(rt_miss) = missing_primary.command else { panic!("expected Router") };
        assert!(validate_router_args(&rt_miss).is_err());

        // Cluster subcommands & WalVoter --restore-quarantine parse cleanly
        let cl = Cli::try_parse_from(["simpledb", "cluster", "validate", "--file", "/tmp/c.json"]).unwrap();
        assert!(matches!(cl.command, Command::Cluster { cmd: ClusterCmd::Validate { .. } }));
        let ho = Cli::try_parse_from([
            "simpledb", "cluster", "handoff", "--managed-cluster", "prod", "--ls", "ls-0", "--to", "dn-1",
            "--etcd-endpoints", "http://127.0.0.1:2379",
        ]).unwrap();
        assert!(matches!(ho.command, Command::Cluster { cmd: ClusterCmd::Handoff { .. } }));
        let wv = Cli::try_parse_from([
            "simpledb", "wal-voter", "--listen", "127.0.0.1:9001", "--multi-ls", "--restore-quarantine",
            "--directory", "/tmp/v", "--tls-cert", "c", "--tls-key", "k", "--tls-client-ca", "ca",
        ]).unwrap();
        assert!(matches!(wv.command, Command::WalVoter { restore_quarantine: true, multi_ls: true, .. }));
    }
}
