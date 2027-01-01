use anyhow::{Result, bail, ensure};
use clap::{Args, Parser, Subcommand};
use simpledb_catalog::native::membership::{
    Automation, Intent, Maintenance, NATIVE_FORMAT, Pod, Request, Switch,
};
use simpledb_common::config::{
    AuditSinkConfig, AuthConfig, LogConfig, NodeFileConfig,
    ObjectStoreConfig as Osc, ObservabilityConfig, OtelConfig, StorageConfig, TlsConfig, TxnConfig,
};
use simpledb_common::native::{
    Backup, ClusterSpec, DEFAULT_VOTERS, Identity, Mode, Node, Placement, Scheduling,
    validate_voters,
};
use simpledb_common::{Datum, Durability as Dur, TenantContext};
use simpledb_mysql_proxy::cli::{MysqlProxyArgs, run_mysql_proxy_cli};
use simpledb_server::native::{
    self,
    membership::{Administration, administer},
};
use simpledb_server::{ServerOptions, start_primary_node, start_primary_node_with_options};
use simpledb_sql::{QueryRequestOpts, SqlEngine};
use simpledb_storage::{PitrTarget, restore_pitr};
use std::fs;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;

macro_rules! set_opt {
    ($($d:expr => $s:expr),* $(,)?) => { $(if let Some(v) = ($s).as_ref() { $d = v.clone(); })* };
    (some $($d:expr => $s:expr),* $(,)?) => { $(if let Some(v) = ($s).as_ref() { $d = Some(v.clone()); })* };
}

#[derive(Parser)]
#[command(
    name = "simpledb",
    version,
    about = "Cloud-native Rust OLTP database (Single-Node & Multi-Raft)"
)]
struct Cli {
    /// Log output format: text or json (overrides SIMPLEDB_LOG_FORMAT).
    #[arg(long, global = true, env = "SIMPLEDB_LOG_FORMAT")]
    log_format: Option<String>,
    /// Tracing filter directive (overrides RUST_LOG, e.g. "info,simpledb_consensus=debug").
    #[arg(long, global = true)]
    log_level: Option<String>,
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    /// Run a Multi-Raft cluster node (consensus + SQL + S3 backup/archive).
    Server {
        #[command(flatten)]
        peer: PeerOptions,
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        bootstrap: bool,
        #[arg(long, conflicts_with = "bootstrap")]
        join: bool,
        #[arg(long)]
        internal_bind: Option<SocketAddr>,
        #[arg(long)]
        sql_bind: Option<SocketAddr>,
        #[arg(long)]
        sql_tls: Option<PathBuf>,
        #[arg(long)]
        auth: Option<PathBuf>,
        /// Total budget for admission drain, leadership transfer and local shutdown.
        #[arg(long, default_value_t = 8, value_parser = clap::value_parser!(u64).range(2..=3600))]
        shutdown_seconds: u64,
        /// Slow query threshold in milliseconds (overrides SIMPLEDB_SLOW_QUERY_MS).
        #[arg(long)]
        slow_query_ms: Option<u64>,
        #[command(flatten)]
        obs: ObsArgs,
    },
    /// Operate and inspect a Multi-Raft cluster (status, membership, GC, archive, restore).
    Cluster {
        #[command(subcommand)]
        operation: ClusterOp,
    },
    /// Run a single-node SimpleDB server directly over memory://, file://, or S3-compatible storage.
    Standalone(StandaloneArgs),
    /// Run a single-node SimpleDB primary server with full JSON config / observability options.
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
    /// Point-in-time recovery (PITR) for single-node object-store volumes.
    Pitr(PitrArgs),
    /// Export local append-only WAL segments into standard object-store WAL files.
    WalExport {
        #[arg(long)]
        storage: String,
    },
    /// Run an in-process single-node SQL micro-benchmark.
    BenchInproc {
        #[arg(long, default_value = "memory://")]
        storage: String,
        #[arg(long, default_value_t = 500)]
        rows: usize,
        #[arg(long, default_value_t = 20_000)]
        iters: usize,
    },
    /// Run the independent MySQL wire-protocol v10 proxy layer in front of SimpleDB.
    MysqlProxy(MysqlProxyArgs),
}

#[derive(Args)]
struct PeerOptions {
    #[arg(long)]
    file: PathBuf,
    #[arg(long)]
    node_id: u64,
    #[arg(long)]
    peer_key: PathBuf,
    #[arg(long)]
    peer_tls: Option<PathBuf>,
    /// JSON list of additional member addresses for discovery after scaling.
    #[arg(long)]
    contacts: Option<PathBuf>,
}

impl PeerOptions {
    fn contacts(&self) -> Result<Vec<simpledb_common::native::Node>> {
        match &self.contacts {
            Some(file) => Ok(serde_json::from_slice(&fs::read(file)?)?),
            None => Ok(vec![]),
        }
    }
    fn network(&self) -> Result<(Arc<ClusterSpec>, native::Network)> {
        let (spec, key, tls) = self.read()?;
        let net = native::network(&spec, self.node_id, &key, tls.as_ref())?;
        native::add_contacts(&net, &self.contacts()?, tls.is_some())?;
        Ok((spec, net))
    }
    fn read(&self) -> Result<(Arc<ClusterSpec>, Vec<u8>, Option<TlsConfig>)> {
        let spec = Arc::new(ClusterSpec::parse(&fs::read(&self.file)?)?);
        let tls = self
            .peer_tls
            .as_ref()
            .map(fs::read)
            .transpose()?
            .map(|b| serde_json::from_slice(&b))
            .transpose()?;
        Ok((spec, fs::read(&self.peer_key)?, tls))
    }
}

#[derive(Args)]
struct Operation {
    #[arg(long)]
    job_id: uuid::Uuid,
    #[arg(long)]
    revision: u64,
    #[arg(long)]
    preview: bool,
}

impl Operation {
    fn request(self, intent: Intent) -> Administration {
        Administration::Submit {
            request: Request {
                job: self.job_id,
                expected: self.revision,
                intent,
            },
            preview: self.preview,
        }
    }
}

#[derive(Args)]
struct PolicyChange {
    /// repair, replica or leader
    #[arg(long)]
    kind: Automation,
    #[arg(long)]
    revision: u64,
}

impl PolicyChange {
    fn set(self, paused: bool) -> Administration {
        Administration::SetAutomation(Switch {
            revision: self.revision,
            kind: self.kind,
            paused,
        })
    }
}

#[derive(Subcommand)]
enum Membership {
    /// Stop scheduling new work of one kind. In-flight operations finish safely.
    Pause(PolicyChange),
    Resume(PolicyChange),
    Status {
        #[arg(long)]
        job_id: Option<uuid::Uuid>,
    },
    Join {
        #[command(flatten)]
        op: Operation,
        #[arg(long)]
        member: PathBuf,
    },
    /// Acquire the placement lock and evacuate leadership without changing voters.
    Maintain {
        #[command(flatten)]
        op: Operation,
        #[arg(long)]
        target: u64,
        #[arg(long)]
        store_id: uuid::Uuid,
        #[arg(long)]
        instance: uuid::Uuid,
        #[arg(long)]
        format: u32,
        #[arg(long, requires = "pvc_uid")]
        pod_uid: Option<uuid::Uuid>,
        #[arg(long, requires = "pod_uid")]
        pvc_uid: Option<uuid::Uuid>,
    },
    /// Recheck all voters immediately before deleting exactly the approved Pod.
    Permit {
        #[arg(long)]
        job_id: uuid::Uuid,
        #[arg(long)]
        revision: u64,
    },
    Drain {
        #[command(flatten)]
        op: Operation,
        #[arg(long)]
        target: u64,
    },
    Cancel {
        #[arg(long)]
        job_id: uuid::Uuid,
        #[arg(long)]
        revision: u64,
    },
}

fn parse_voters_arg(s: &str) -> Result<usize, String> {
    let n: usize = s
        .parse()
        .map_err(|_| format!("invalid voter count '{s}'; expected 1, 3, or 5"))?;
    validate_voters(n).map_err(|e| e.to_string())
}

#[derive(Subcommand)]
enum ClusterOp {
    NativeFormat,
    /// Generate a validated bootstrap ClusterSpec JSON manifest with 1, 3, or 5 Raft voters per group.
    InitNative {
        /// Raft voter count per group (`1`, `3`, or `5`).
        #[arg(long, default_value_t = DEFAULT_VOTERS, value_parser = parse_voters_arg)]
        voters: usize,
        /// Total initial cluster nodes (defaults to `--voters`).
        #[arg(long)]
        nodes: Option<usize>,
        /// Number of initial data streams (`ls-0 .. ls-(N-1)`).
        #[arg(long, default_value_t = 3, value_parser = clap::value_parser!(u16).range(1..=64))]
        streams: u16,
        /// Recovery object store root (`s3://bucket/prefix`).
        #[arg(long, default_value = "s3://simpledb/native-demo")]
        dr_root: String,
        /// Enforce anti-quorum zone spread across at least 3 failure zones (for 3- or 5-voter clusters).
        #[arg(long)]
        require_three_zones: bool,
        /// Use Strict (zero-RPO) backup mode instead of Balanced.
        #[arg(long)]
        strict: bool,
        /// Base TCP port for SQL listeners (node `i` uses `base_sql_port + i - 1`).
        #[arg(long, default_value_t = 19001)]
        base_sql_port: u16,
        /// Base TCP port for internal Raft/RPC listeners (node `i` uses `base_internal_port + i - 1`).
        #[arg(long, default_value_t = 19101)]
        base_internal_port: u16,
        /// Optional output file path (prints pretty JSON to stdout when omitted).
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Loopback mTLS liveness. No consensus, DNS, SQL or S3 dependencies.
    NativeLive {
        #[arg(long)]
        peer_tls: PathBuf,
        #[arg(long, default_value_t = 9300)]
        port: u16,
    },
    ValidateNative {
        #[arg(long)]
        file: PathBuf,
        /// Optional assertion that the manifest specifies exactly this voter count (`1`, `3`, or `5`).
        #[arg(long, value_parser = parse_voters_arg)]
        voters: Option<usize>,
    },
    NativeStatus(PeerOptions),
    Membership {
        #[command(flatten)]
        peer: PeerOptions,
        #[command(subcommand)]
        action: Membership,
    },
    /// Replay the source HEAD and check every object without changing anything.
    InspectArchive {
        #[arg(long)]
        source: String,
    },
    /// Preview the MVCC cutoff. Only --apply advances it on all data groups.
    GcNative {
        #[command(flatten)]
        peer: PeerOptions,
        #[arg(long)]
        job_id: uuid::Uuid,
        /// Inclusive TSO cutoff. Use a value observed on this generation.
        #[arg(long)]
        through: u64,
        #[arg(long, value_parser = clap::value_parser!(u64).range(10..))]
        retain_seconds: u64,
        #[arg(long)]
        apply: bool,
    },
    /// Permanently stop admission. Finishing requires a fresh, replayable global cut.
    RetireNative {
        #[command(flatten)]
        peer: PeerOptions,
        #[arg(long)]
        job_id: uuid::Uuid,
        #[arg(long, default_value_t = 180)]
        timeout_secs: u64,
    },
    /// Seal an isolated source and prepare the successor's independent images.
    RestoreNative {
        #[arg(long)]
        source: String,
        #[arg(long)]
        target: PathBuf,
        #[arg(long)]
        job_id: uuid::Uuid,
        #[arg(long)]
        isolation: PathBuf,
    },
    VerifyNativeBase {
        #[arg(long)]
        file: PathBuf,
    },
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
    fn merge_into(&self, base: Option<TlsConfig>) -> Result<Option<TlsConfig>> {
        ensure!(
            self.tls_cert.is_some() == self.tls_key.is_some(),
            "both --tls-cert and --tls-key must be provided together"
        );
        let Some(mut cfg) = (match (&self.tls_cert, &self.tls_key) {
            (Some(c), Some(k)) => Some(TlsConfig {
                cert_path: c.clone(),
                key_path: k.clone(),
                client_ca_path: base.and_then(|b| b.client_ca_path),
            }),
            _ => base,
        }) else {
            ensure!(
                self.tls_client_ca.is_none(),
                "--tls-client-ca requires TLS cert/key (via flags or config file)"
            );
            return Ok(None);
        };
        set_opt! { some cfg.client_ca_path => self.tls_client_ca };
        Ok(Some(cfg))
    }
}

#[derive(Args, Debug, Clone)]
struct ObsArgs {
    /// Optional JSON observability configuration file (log, metrics_bind, diagnostics, audit_sink, otel).
    #[arg(long, env = "SIMPLEDB_OBS_CONFIG")]
    obs_config: Option<String>,
    /// Dedicated HTTP bind address for /metrics, /health, /ready (e.g. 0.0.0.0:9100).
    #[arg(long, env = "SIMPLEDB_METRICS_BIND")]
    metrics_bind: Option<SocketAddr>,
    /// Optional Bearer token required to scrape /metrics and /v1/metrics.
    #[arg(long, env = "SIMPLEDB_METRICS_AUTH_TOKEN")]
    metrics_auth_token: Option<String>,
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
    /// Head sampling ratio for OTLP traces (0.0..=1.0).
    #[arg(long, env = "SIMPLEDB_OTLP_SAMPLE_RATIO")]
    otlp_sample_ratio: Option<f64>,
}

impl ObsArgs {
    fn load_file(&self) -> Result<ObservabilityConfig> {
        Ok(self
            .obs_config
            .as_deref()
            .map(ObservabilityConfig::load_from_json_file)
            .transpose()?
            .unwrap_or_default())
    }
    fn merge_audit_sink(&self, base: Option<AuditSinkConfig>) -> Result<Option<AuditSinkConfig>> {
        let mut c = base.unwrap_or_default();
        if let Some(u) = self.audit_storage.as_deref() {
            c.object_store = Some(parse_uri(u)?);
        }
        set_opt! { some
            c.webhook_url => self.audit_webhook,
            c.webhook_secret => self.audit_webhook_secret,
            c.otlp_logs_endpoint => self.otlp_logs_endpoint
        };
        Ok(c.is_enabled().then_some(c))
    }
    fn resolve_metrics_bind(&self, file_bind: Option<&str>) -> Result<Option<SocketAddr>> {
        if let Some(a) = self.metrics_bind {
            return Ok(Some(a));
        }
        file_bind
            .filter(|s| !s.trim().is_empty())
            .map(|s| s.parse::<SocketAddr>().map_err(|e| anyhow::anyhow!("invalid metrics_bind '{s}': {e}")))
            .transpose()
    }
    fn resolve_otel(&self, svc: &str, base: Option<OtelConfig>) -> Option<OtelConfig> {
        let mut out = merge_otel(self.otlp_traces_endpoint.as_ref(), svc, base);
        if let (Some(c), Some(r)) = (out.as_mut(), self.otlp_sample_ratio) {
            c.sample_ratio = r.clamp(0.0, 1.0);
        }
        out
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
    tls: ServerTlsArgs,
    #[command(flatten)]
    obs: ObsArgs,
}

impl NodeCommon {
    fn resolve(
        &self,
        cli_gc_ms: Option<u64>,
        cli_tok: Option<String>,
    ) -> Result<(String, StorageConfig, TxnConfig, AuthConfig, ServerOptions)> {
        let file = self
            .config
            .as_deref()
            .map(NodeFileConfig::load_from_json_file)
            .transpose()?
            .unwrap_or_default();
        let cid = self
            .cell_id
            .clone()
            .or(file.cell_id)
            .unwrap_or_else(|| "default".into());
        let mut scfg = file.storage.unwrap_or_else(|| StorageConfig {
            object_store: Osc::LocalFs {
                root: "/tmp/simpledb".into(),
            },
            ..Default::default()
        });
        if let Some(ref uri) = self.storage {
            scfg.object_store = parse_uri(uri)?;
        }
        set_opt! {
            scfg.group_commit_interval_ms => cli_gc_ms,
            scfg.compaction_io_limit_bytes_per_sec => self.compaction_io_limit_bps
        };
        set_opt! { some scfg.local_disk_cache_dir => self.cache_dir };
        let mut auth = file.auth.unwrap_or_default();
        auth.auth_enabled |= self.auth_enabled;
        set_opt! { some auth.admin_token => cli_tok.filter(|s| !s.trim().is_empty()) };
        let obs_file = self.obs.load_file()?;
        let mut diagnostics = file.diagnostics.unwrap_or(obs_file.diagnostics);
        set_opt! { diagnostics.slow_query_threshold_ms => self.slow_query_ms };
        let metrics_bind = self
            .obs
            .resolve_metrics_bind(file.metrics_bind.as_deref().or(obs_file.metrics_bind.as_deref()))?;
        let metrics_auth_token = self
            .obs
            .metrics_auth_token
            .clone()
            .or(file.metrics_auth_token)
            .or(obs_file.metrics_auth_token)
            .filter(|s| !s.trim().is_empty());
        let opts = ServerOptions {
            tls: self.tls.merge_into(file.tls)?,
            client_tls: file.client_tls,
            diagnostics,
            audit_sink: self.obs.merge_audit_sink(file.audit_sink.or(obs_file.audit_sink))?,
            otel: self.obs.resolve_otel("simpledb-primary", file.otel.or(obs_file.otel)),
            oidc: file.oidc,
            metrics_bind,
            metrics_auth_token,
            max_prometheus_groups: obs_file.max_prometheus_groups,
            ..Default::default()
        };
        Ok((cid, scfg, file.txn.unwrap_or_default(), auth, opts))
    }
}

#[derive(Args, Debug, Clone)]
struct StandaloneArgs {
    #[arg(long, default_value = "127.0.0.1:8000")]
    listen: SocketAddr,
    #[arg(long, default_value = "file:///tmp/simpledb")]
    storage: String,
    #[arg(long)]
    cache_dir: Option<String>,
    #[arg(long, default_value_t = 5)]
    group_commit_ms: u64,
    #[arg(long, default_value_t = false)]
    auth_enabled: bool,
    #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")]
    admin_token: Option<String>,
    #[arg(long)]
    slow_query_ms: Option<u64>,
    #[command(flatten)]
    tls: ServerTlsArgs,
    #[command(flatten)]
    obs: ObsArgs,
}

#[derive(Args, Debug, Clone)]
struct PitrArgs {
    #[arg(long)]
    source: String,
    #[arg(long)]
    target: String,
    #[arg(long)]
    to_lsn: Option<u64>,
    #[arg(long)]
    to_time: Option<String>,
}

fn parse_uri(u: &str) -> Result<Osc> {
    Osc::from_uri(u).map_err(|e| anyhow::anyhow!(e))
}

fn storage_cfg(uri: &str, gc_ms: u64) -> Result<StorageConfig> {
    Ok(StorageConfig {
        object_store: parse_uri(uri)?,
        group_commit_interval_ms: gc_ms,
        ..Default::default()
    })
}

fn merge_otel(ep: Option<&String>, svc: &str, base: Option<OtelConfig>) -> Option<OtelConfig> {
    let Some(ep) = ep else { return base };
    let mut c = base.unwrap_or_else(|| OtelConfig {
        service_name: svc.into(),
        ..Default::default()
    });
    c.otlp_traces_endpoint = Some(ep.clone());
    Some(c)
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _ = term.recv() => tracing::info!("received SIGTERM — initiating graceful shutdown"),
            ctrl = tokio::signal::ctrl_c() => {
                ctrl?;
                tracing::info!("received SIGINT — initiating graceful shutdown");
            }
        }
    }
    #[cfg(not(unix))]
    {
        tokio::signal::ctrl_c().await?;
        tracing::info!("received SIGINT — initiating graceful shutdown");
    }
    Ok(())
}

fn main() -> Result<()> {
    // 8 MiB worker thread stack matches the SQL frontend's recursion budget for nested subqueries.
    let rt = tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(8 << 20)
        .enable_all()
        .build()?;
    let result = rt.block_on(run());
    rt.shutdown_background();
    result
}

async fn run() -> Result<()> {
    let cli = Cli::parse();
    let file_log_cfg = load_command_log_config(&cli.command);
    let log_cfg = simpledb_server::logging::resolve_log_config(
        file_log_cfg,
        cli.log_format.as_deref(),
        cli.log_level.as_deref(),
    );
    simpledb_server::logging::init_tracing(&log_cfg);
    match cli.command {
        Command::Cluster { operation } => run_cluster_op(operation).await?,
        Command::Server {
            peer,
            store,
            bootstrap,
            join,
            internal_bind,
            sql_bind,
            sql_tls,
            auth,
            shutdown_seconds,
            slow_query_ms,
            obs,
        } => {
            let (spec, key, tls) = peer.read()?;
            let public_tls = sql_tls
                .map(fs::read)
                .transpose()?
                .map(|b| serde_json::from_slice(&b))
                .transpose()?;
            let auth = auth
                .map(fs::read)
                .transpose()?
                .map(|b| serde_json::from_slice(&b))
                .transpose()?
                .unwrap_or_default();
            let obs_file = obs.load_file()?;
            let mut diagnostics = obs_file.diagnostics;
            set_opt! { diagnostics.slow_query_threshold_ms => slow_query_ms };
            let server_opts = ServerOptions {
                diagnostics,
                audit_sink: obs.merge_audit_sink(obs_file.audit_sink)?,
                otel: obs.resolve_otel("simpledb-native", obs_file.otel),
                metrics_bind: obs.resolve_metrics_bind(obs_file.metrics_bind.as_deref())?,
                metrics_auth_token: obs
                    .metrics_auth_token
                    .clone()
                    .or(obs_file.metrics_auth_token)
                    .filter(|s| !s.trim().is_empty()),
                max_prometheus_groups: obs_file.max_prometheus_groups,
                ..Default::default()
            };
            let opts = native::Options {
                spec,
                node: peer.node_id,
                dir: store,
                bootstrap,
                internal_bind,
                key,
                tls,
            };
            let service = if join {
                native::join(opts, &peer.contacts()?).await?
            } else {
                native::start(opts).await?
            };
            tracing::info!(node = peer.node_id, "native internal listener started");
            let mut sql = simpledb_router::native::http::start_with_options(
                &service,
                sql_bind,
                public_tls,
                auth,
                server_opts,
            )
            .await?;
            tokio::select! {
                result = shutdown_signal() => result?,
                _ = service.critical_worker_exit() => anyhow::bail!("native worker stopped unexpectedly"),
                r = &mut sql => { r??; anyhow::bail!("SQL listener stopped") }
            }
            use tokio::time::{Duration, Instant, timeout_at};
            let deadline = Instant::now() + Duration::from_secs(shutdown_seconds);
            let drain_until = deadline - Duration::from_secs((shutdown_seconds / 4).max(1));
            if timeout_at(drain_until, service.cluster.prepare_exit())
                .await
                .is_err()
            {
                tracing::warn!("drain budget reached, outstanding outcomes require lookup");
            }
            let cleanup = async {
                service.shutdown().await;
                sql.await??;
                Ok::<_, anyhow::Error>(())
            };
            match timeout_at(deadline, cleanup).await {
                Ok(result) => result?,
                Err(_) => tracing::warn!("shutdown deadline reached, recovering on next boot"),
            }
        }
        Command::Standalone(a) => run_standalone(a).await?,
        Command::Primary {
            listen,
            common,
            group_commit_ms,
            admin_token,
        } => {
            let (cid, scfg, txn, auth, opts) = common.resolve(group_commit_ms, admin_token)?;
            let desc = format!("{:?}", scfg.object_store);
            let node =
                start_primary_node_with_options(listen, cid, scfg, txn, auth, opts).await?;
            let u = node.url();
            tracing::info!("SimpleDB Primary listening on {u} (storage={desc}, ui={u}/ui)");
            shutdown_signal().await?;
            node.shutdown().await;
        }
        Command::Pitr(a) => run_pitr(a).await?,
        Command::WalExport { storage } => {
            let Osc::LocalFs { root } = parse_uri(&storage)? else {
                bail!("wal-export requires a local file:// volume");
            };
            simpledb_storage::ObjectStoreClient::export_local_wal(std::path::Path::new(&root))?;
        }
        Command::BenchInproc {
            storage,
            rows,
            iters,
        } => run_inproc_bench(&storage, rows, iters).await?,
        Command::MysqlProxy(args) => run_mysql_proxy_cli(args).await?,
    }
    Ok(())
}

async fn run_cluster_op(operation: ClusterOp) -> Result<()> {
    let out = match operation {
        ClusterOp::NativeLive { peer_tls, port } => {
            let cfg: TlsConfig = serde_json::from_slice(&fs::read(peer_tls)?)?;
            let client = simpledb_common::config::ClientTlsConfig {
                ca_cert_path: cfg.client_ca_path,
                client_cert_path: Some(cfg.cert_path),
                client_key_path: Some(cfg.key_path),
            };
            let url = format!("https://127.0.0.1:{port}/live");
            let response = simpledb_server::tls::build_http_client(Some(&client), 1, 1)?
                .get(url)
                .timeout(std::time::Duration::from_secs(2))
                .send()
                .await?;
            ensure!(
                response.status() == 200 && response.text().await? == "ok",
                "local listener unavailable"
            );
            serde_json::json!({"live": true})
        }
        ClusterOp::NativeFormat => serde_json::json!({"native_format": NATIVE_FORMAT}),
        ClusterOp::InitNative {
            voters,
            nodes,
            streams,
            dr_root,
            require_three_zones,
            strict,
            base_sql_port,
            base_internal_port,
            output,
        } => {
            let spec = build_native_manifest(
                voters,
                nodes,
                usize::from(streams),
                dr_root,
                require_three_zones,
                strict,
                base_sql_port,
                base_internal_port,
            )?;
            if let Some(path) = output {
                fs::write(&path, serde_json::to_vec_pretty(&spec)?)?;
                spec.summary()
            } else {
                serde_json::to_value(&spec)?
            }
        }
        ClusterOp::Membership { peer, action } => {
            let (_, net) = peer.network()?;
            let cmd = match action {
                Membership::Pause(op) => op.set(true),
                Membership::Resume(op) => op.set(false),
                Membership::Status { job_id } => Administration::Status(job_id),
                Membership::Join { op, member } => {
                    op.request(Intent::Join(serde_json::from_slice(&fs::read(member)?)?))
                }
                Membership::Maintain {
                    op,
                    target,
                    store_id,
                    instance,
                    format,
                    pod_uid,
                    pvc_uid,
                } => op.request(Intent::Maintain(Maintenance {
                    node: target,
                    store: store_id,
                    instance,
                    format,
                    pod: pod_uid.zip(pvc_uid).map(|(uid, pvc)| Pod { uid, pvc }),
                })),
                Membership::Permit { job_id, revision } => Administration::Permit {
                    job: job_id,
                    revision,
                },
                Membership::Drain { op, target } => op.request(Intent::Drain(target)),
                Membership::Cancel { job_id, revision } => Administration::Cancel {
                    job: job_id,
                    revision,
                },
            };
            serde_json::to_value(administer(&net, cmd).await?)?
        }
        ClusterOp::ValidateNative { file, voters } => {
            let spec = ClusterSpec::parse(&fs::read(file)?)?;
            if let Some(expected) = voters {
                ensure!(
                    spec.voters == expected,
                    "manifest voter count {} does not match expected --voters {}",
                    spec.voters,
                    expected
                );
            }
            spec.summary()
        }
        ClusterOp::VerifyNativeBase { file } => {
            let spec = Arc::new(ClusterSpec::parse(&fs::read(file)?)?);
            serde_json::to_value(native::verify_baseline(spec).await?)?
        }
        ClusterOp::InspectArchive { source } => {
            serde_json::to_value(native::inspect_archive(&source).await?)?
        }
        ClusterOp::RestoreNative {
            source,
            target,
            job_id,
            isolation,
        } => {
            let spec = Arc::new(ClusterSpec::parse(&fs::read(target)?)?);
            let proof = serde_json::from_slice(&fs::read(isolation)?)?;
            serde_json::to_value(native::restore_native(&source, spec, job_id, proof).await?)?
        }
        ClusterOp::GcNative {
            peer,
            job_id,
            through,
            retain_seconds,
            apply,
        } => {
            let (_, net) = peer.network()?;
            let request = native::Collect {
                job: job_id,
                through,
                retain_secs: retain_seconds,
                apply,
            };
            serde_json::to_value(native::collect_native(&net, request).await?)?
        }
        ClusterOp::RetireNative {
            peer,
            job_id,
            timeout_secs,
        } => {
            let (spec, net) = peer.network()?;
            serde_json::to_value(
                native::retire_native(
                    spec,
                    &net,
                    job_id,
                    std::time::Duration::from_secs(timeout_secs),
                )
                .await?,
            )?
        }
        ClusterOp::NativeStatus(peer) => {
            let (_, net) = peer.network()?;
            serde_json::to_value(native::inspect(&net, peer.node_id).await?)?
        }
    };
    println!("{}", serde_json::to_string_pretty(&out)?);
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_native_manifest(
    voters: usize,
    nodes: Option<usize>,
    streams: usize,
    dr_root: String,
    require_three_zones: bool,
    strict: bool,
    base_sql_port: u16,
    base_internal_port: u16,
) -> Result<ClusterSpec> {
    let voters = validate_voters(voters)?;
    let node_count = nodes.unwrap_or(voters);
    ensure!(
        node_count >= voters,
        "--nodes ({node_count}) must be at least --voters ({voters})"
    );
    let mut node_list = Vec::with_capacity(node_count);
    for idx in 0..node_count {
        let id = idx as u64 + 1;
        let offset = u16::try_from(idx).map_err(|_| anyhow::anyhow!("too many nodes"))?;
        let sql_port = base_sql_port
            .checked_add(offset)
            .ok_or_else(|| anyhow::anyhow!("SQL port range overflow"))?;
        let internal_port = base_internal_port
            .checked_add(offset)
            .ok_or_else(|| anyhow::anyhow!("internal port range overflow"))?;
        node_list.push(Node {
            id,
            store_id: uuid::Uuid::new_v4(),
            host: format!("db-{id}"),
            zone: Some(format!("zone-{id}")),
            sql: format!("http://127.0.0.1:{sql_port}"),
            internal: format!("http://127.0.0.1:{internal_port}"),
            peer_cert_sha256: None,
            meta: true,
            data: true,
        });
    }
    let meta: Vec<u64> = (1..=voters as u64).collect();
    let mut stream_map = std::collections::BTreeMap::new();
    for s in 0..streams {
        let group_voters: Vec<u64> = (0..voters)
            .map(|k| ((s + k) % node_count) as u64 + 1)
            .collect();
        stream_map.insert(format!("ls-{s}"), group_voters);
    }
    let spec = ClusterSpec {
        identity: Identity {
            cluster_uuid: uuid::Uuid::new_v4(),
            generation: 1,
        },
        bootstrap_id: uuid::Uuid::new_v4(),
        voters,
        placement: if require_three_zones {
            Placement::RequireThreeZones
        } else {
            Placement::PreferZone
        },
        scheduling: Scheduling::default(),
        dr: Backup {
            root: dr_root,
            mode: if strict { Mode::Strict } else { Mode::Balanced },
            interval_ms: 200,
            max_unprotected_bytes: 8 << 30,
            reserve_disk_bytes: 1 << 30,
        },
        nodes: node_list,
        meta,
        streams: stream_map,
        default_cell: "ls-0".into(),
    };
    spec.validate()?;
    Ok(spec)
}

fn load_command_log_config(cmd: &Command) -> Option<LogConfig> {
    match cmd {
        Command::Server { obs, .. } => obs.load_file().ok().map(|f| f.log),
        Command::Standalone(a) => a.obs.load_file().ok().map(|f| f.log),
        Command::Primary { common, .. } => {
            let from_node = common
                .config
                .as_deref()
                .and_then(|p| NodeFileConfig::load_from_json_file(p).ok())
                .and_then(|f| f.log);
            from_node.or_else(|| common.obs.load_file().ok().map(|f| f.log))
        }
        Command::MysqlProxy(args) => args
            .config
            .as_deref()
            .and_then(|p| simpledb_mysql_proxy::MysqlProxyConfig::load_from_json_file(p).ok())
            .map(|c| LogConfig {
                format: c.log_format,
                level: c.log_level,
                ..LogConfig::default()
            }),
        _ => None,
    }
}

async fn run_standalone(a: StandaloneArgs) -> Result<()> {
    let mut scfg = storage_cfg(&a.storage, a.group_commit_ms)?;
    scfg.local_disk_cache_dir = a.cache_dir;
    let obs_file = a.obs.load_file()?;
    let mut diagnostics = obs_file.diagnostics;
    set_opt! { diagnostics.slow_query_threshold_ms => a.slow_query_ms };
    let opts = ServerOptions {
        tls: a.tls.to_config()?,
        diagnostics,
        audit_sink: a.obs.merge_audit_sink(obs_file.audit_sink)?,
        otel: a.obs.resolve_otel("simpledb-standalone", obs_file.otel),
        metrics_bind: a.obs.resolve_metrics_bind(obs_file.metrics_bind.as_deref())?,
        metrics_auth_token: a
            .obs
            .metrics_auth_token
            .clone()
            .or(obs_file.metrics_auth_token)
            .filter(|s| !s.trim().is_empty()),
        max_prometheus_groups: obs_file.max_prometheus_groups,
        ..Default::default()
    };
    let acfg = AuthConfig {
        auth_enabled: a.auth_enabled,
        admin_token: a.admin_token.filter(|s| !s.trim().is_empty()),
    };
    let node = start_primary_node_with_options(
        a.listen,
        "standalone",
        scfg,
        TxnConfig::default(),
        acfg,
        opts,
    )
    .await?;
    let (u, uri) = (
        node.url(),
        simpledb_common::config::redact_storage_uri(&a.storage),
    );
    tracing::info!("SimpleDB Standalone ready at {u} (storage={uri}, ui={u}/ui)");
    shutdown_signal().await?;
    node.shutdown().await;
    Ok(())
}

async fn run_pitr(a: PitrArgs) -> Result<()> {
    let (src, dst) = (parse_uri(&a.source)?, parse_uri(&a.target)?);
    let pt = match (a.to_lsn, a.to_time) {
        (Some(_), Some(_)) => bail!("cannot specify both --to-lsn and --to-time"),
        (None, None) => bail!("must provide either --to-lsn or --to-time"),
        (Some(l), None) => PitrTarget::Lsn(l),
        (None, Some(ts)) => PitrTarget::TimestampMs(if let Ok(v) = ts.parse() {
            v
        } else {
            u64::try_from(
                chrono::DateTime::parse_from_rfc3339(&ts)
                    .map_err(|e| anyhow::anyhow!("invalid --to-time '{ts}': {e}"))?
                    .timestamp_millis(),
            )
            .map_err(|_| anyhow::anyhow!("--to-time '{ts}' precedes Unix epoch"))?
        }),
    };
    println!(
        "{}",
        serde_json::to_string_pretty(&restore_pitr(&src, &dst, pt).await?)?
    );
    Ok(())
}

async fn bench_loop(
    sql: &SqlEngine,
    t: &TenantContext,
    n: usize,
    dur: Dur,
    q: &str,
    f: impl Fn(usize) -> Datum,
) -> Result<f64> {
    let (o, t0) = (
        QueryRequestOpts {
            durability: dur,
            ..Default::default()
        },
        Instant::now(),
    );
    for i in 0..n {
        sql.execute(t, o.clone(), q, &[f(i)]).await?;
    }
    Ok(t0.elapsed().as_secs_f64())
}

async fn run_inproc_bench(storage: &str, rows: usize, iters: usize) -> Result<()> {
    let (rows, iters) = (rows.max(1), iters.max(1));
    let scfg = storage_cfg(storage, 2)?;
    let node = start_primary_node(
        "127.0.0.1:0".parse()?,
        "bench",
        scfg,
        TxnConfig::default(),
        AuthConfig::default(),
    )
    .await?;
    let (sql, t) = (node.state.sql(), TenantContext::default_tenant());
    let opt = |dur| QueryRequestOpts {
        durability: dur,
        ..Default::default()
    };
    for ddl in [
        "CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64), cnt BIGINT)",
        "CREATE TABLE ev (id BIGINT PRIMARY KEY, payload JSON NOT NULL)",
        "CREATE INDEX idx_ev ON ev (payload) USING INVERTED",
    ] {
        sql.execute(&t, opt(Dur::Sync), ddl, &[]).await?;
    }
    let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"];
    for i in 1..=rows {
        let id = Datum::Int64(i as i64);
        let j = format!(
            r#"{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}"#,
            cities[i % 5],
            (i % 100) + 1
        );
        sql.execute(
            &t,
            opt(Dur::Async),
            "INSERT INTO kv (id, val, cnt) VALUES (?, ?, 0)",
            &[id.clone(), Datum::String(format!("v{i}"))],
        )
        .await?;
        sql.execute(
            &t,
            opt(Dur::Async),
            "INSERT INTO ev (id, payload) VALUES (?, ?)",
            &[id, Datum::String(j)],
        )
        .await?;
    }
    let sel = "SELECT id, val, cnt FROM kv WHERE id = ?";
    let _ = sql
        .execute(&t, opt(Dur::Sync), sel, &[Datum::Int64(1)])
        .await?;
    let id_fn = |i| Datum::Int64(((i % rows) + 1) as i64);
    let dt_sel = bench_loop(&sql, &t, iters, Dur::Sync, sel, id_fn).await?;
    sql.storage().compact_now(0).await?;
    bench_loop(&sql, &t, rows, Dur::Sync, sel, |i| {
        Datum::Int64((i + 1) as i64)
    })
    .await?;
    let dt_sst = bench_loop(&sql, &t, iters, Dur::Sync, sel, id_fn).await?;
    let sub = (iters / 4).max(1);
    let jq = concat!(
        "SELECT id, payload->>'$.user.city' FROM ev ",
        "WHERE payload->>'$.user.city' = ? LIMIT 10"
    );
    let dt_json = bench_loop(&sql, &t, sub, Dur::Sync, jq, |i| {
        Datum::String(cities[i % 5].into())
    })
    .await?;
    let uq = "UPDATE kv SET cnt = cnt + 1 WHERE id = ?";
    let dt_upd = bench_loop(&sql, &t, sub, Dur::Async, uq, id_fn).await?;
    println!("=== SimpleDB In-Process Micro-Bench (storage={storage}, rows={rows}) ===");
    for (lbl, n, s) in [
        ("Point SELECT (MemTable):", iters, dt_sel),
        ("Point SELECT (SST):", iters, dt_sst),
        ("JSON Inverted LIMIT 10:", sub, dt_json),
        ("Point UPDATE (Async):", sub, dt_upd),
    ] {
        println!(
            "{lbl:<25}{:.0} ops/s ({:.2} us/op)",
            n as f64 / s,
            s * 1e6 / n as f64
        );
    }
    node.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unified_cli_parses_single_node_and_multi_raft_subcommands() {
        let s = Cli::try_parse_from([
            "simpledb",
            "standalone",
            "--listen",
            "127.0.0.1:8000",
            "--storage",
            "memory://",
        ])
        .unwrap();
        assert!(matches!(s.command, Command::Standalone(_)));

        let p = Cli::try_parse_from([
            "simpledb",
            "primary",
            "--listen",
            "127.0.0.1:8080",
            "--storage",
            "file:///tmp/smdb-primary",
        ])
        .unwrap();
        assert!(matches!(p.command, Command::Primary { .. }));

        let r = Cli::try_parse_from([
            "simpledb",
            "server",
            "--file",
            "/tmp/cluster.json",
            "--node-id",
            "1",
            "--peer-key",
            "/tmp/peer.key",
            "--store",
            "/tmp/store",
            "--bootstrap",
        ])
        .unwrap();
        assert!(matches!(r.command, Command::Server { bootstrap: true, .. }));

        let c = Cli::try_parse_from(["simpledb", "cluster", "native-format"]).unwrap();
        assert!(matches!(
            c.command,
            Command::Cluster {
                operation: ClusterOp::NativeFormat
            }
        ));

        let pitr = Cli::try_parse_from([
            "simpledb",
            "pitr",
            "--source",
            "file:///tmp/src",
            "--target",
            "file:///tmp/dst",
            "--to-lsn",
            "42",
        ])
        .unwrap();
        assert!(matches!(pitr.command, Command::Pitr(_)));

        // Removed etcd / managed / router / replica / wal-voter / tso subcommands must be rejected.
        for removed in [
            "replica",
            "router",
            "data-node",
            "wal-voter",
            "tso",
            "coord-bootstrap",
        ] {
            assert!(
                Cli::try_parse_from(["simpledb", removed]).is_err(),
                "legacy subcommand '{removed}' must be removed"
            );
        }
    }
    #[test]
    fn test_mysql_proxy_cli_subcommand_parsing() {
        let cli = Cli::try_parse_from([
            "simpledb", "--log-format", "json", "mysql-proxy", "--listen", "127.0.0.1:13306", "--admin-listen", "127.0.0.1:19306",
            "--upstream", "http://127.0.0.1:8000", "--default-tenant", "acme", "--require-tls",
            "--slow-query-ms", "25", "--otlp-traces-endpoint", "http://127.0.0.1:4318",
        ]).unwrap();
        assert_eq!(cli.log_format.as_deref(), Some("json"));
        let Command::MysqlProxy(args) = cli.command else { panic!("expected MysqlProxy subcommand") };
        assert_eq!(args.listen, Some("127.0.0.1:13306".parse().unwrap()));
        assert_eq!(args.admin_listen, Some("127.0.0.1:19306".parse().unwrap()));
        assert_eq!(args.upstream.as_deref(), Some("http://127.0.0.1:8000"));
        assert_eq!(args.default_tenant.as_deref(), Some("acme"));
        assert!(args.require_tls);
        assert_eq!(args.slow_query_ms, Some(25));
        assert_eq!(args.otlp_traces_endpoint.as_deref(), Some("http://127.0.0.1:4318"));
    }

    #[test]
    fn test_init_native_and_validate_voters_cli() {
        for v in [1usize, 3, 5] {
            let cli = Cli::try_parse_from([
                "simpledb",
                "cluster",
                "init-native",
                "--voters",
                &v.to_string(),
                "--require-three-zones",
            ])
            .unwrap();
            let Command::Cluster {
                operation: ClusterOp::InitNative { voters, require_three_zones, .. },
            } = cli.command
            else {
                panic!("expected InitNative");
            };
            assert_eq!(voters, v);
            assert!(require_three_zones);

            let spec = build_native_manifest(
                v,
                None,
                3,
                "s3://simpledb/test".into(),
                true,
                false,
                19001,
                19101,
            )
            .unwrap();
            assert_eq!(spec.voters, v);
            assert_eq!(spec.meta.len(), v);
            assert!(spec.streams.values().all(|sv| sv.len() == v));
            let json = serde_json::to_vec(&spec).unwrap();
            let reparsed = ClusterSpec::parse(&json).unwrap();
            assert_eq!(reparsed, spec);
        }

        // Default --voters must be 3 for backward compatibility.
        let def = Cli::try_parse_from(["simpledb", "cluster", "init-native"]).unwrap();
        let Command::Cluster {
            operation: ClusterOp::InitNative { voters, .. },
        } = def.command
        else {
            panic!("expected InitNative");
        };
        assert_eq!(voters, 3);

        // Invalid even / zero / >5 voter counts must be rejected by CLI parser.
        for bad in ["0", "2", "4", "6", "7"] {
            assert!(
                Cli::try_parse_from(["simpledb", "cluster", "init-native", "--voters", bad])
                    .is_err(),
                "voter count {bad} must be rejected"
            );
            assert!(
                Cli::try_parse_from([
                    "simpledb",
                    "cluster",
                    "validate-native",
                    "--file",
                    "/tmp/cluster.json",
                    "--voters",
                    bad
                ])
                .is_err(),
                "validate-native --voters {bad} must be rejected"
            );
        }
    }
}
