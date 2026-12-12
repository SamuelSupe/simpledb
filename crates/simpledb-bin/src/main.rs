use std::net::SocketAddr; use std::time::Instant; use anyhow::{Result, bail}; use clap::{Args, Parser, Subcommand, ValueEnum};
use simpledb_common::config::{ AuditSinkConfig, AuthConfig, ClientTlsConfig, CoordinatorConfig, DiagnosticsConfig, EtcdConfig,
    EtcdCoordMode, HaConfig, NodeFileConfig, ObjectStoreConfig, OtelConfig, StorageConfig, TlsConfig, TxnConfig, };
use simpledb_common::{Datum, Durability, TenantContext}; use simpledb_router::{RouterOptions, start_router_node_with_options};
use simpledb_server::{ServerOptions, start_primary_node, start_primary_node_with_options, start_replica_node_with_options};
use simpledb_sql::QueryRequestOpts; use simpledb_storage::{PitrTarget, bootstrap_etcd_from_object_store, restore_pitr_with_coord};
use tracing_subscriber::EnvFilter;
#[derive(Parser, Debug)] #[command(name = "simpledb", about = "Cloud-native Rust OLTP database over HTTP + Apache OpenDAL Object Storage")]
struct Cli { #[command(subcommand)] command: Command }
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)] enum CoordBackendArg { ObjectStore, Etcd }
#[derive(ValueEnum, Debug, Clone, Copy, PartialEq, Eq)] enum EtcdModeArg { Full, LeaseOnly }
#[derive(Args, Debug, Clone)] struct CoordArgs {
    #[arg(long, env = "SIMPLEDB_COORD_BACKEND", value_enum, default_value_t = CoordBackendArg::ObjectStore)] coord_backend: CoordBackendArg,
    #[arg(long, env = "SIMPLEDB_ETCD_ENDPOINTS", value_delimiter = ',')] etcd_endpoints: Vec<String>,
    #[arg(long, env = "SIMPLEDB_ETCD_PREFIX", default_value = "/simpledb")] etcd_prefix: String,
    #[arg(long, env = "SIMPLEDB_ETCD_MODE", value_enum, default_value_t = EtcdModeArg::Full)] etcd_mode: EtcdModeArg,
    #[arg(long, env = "SIMPLEDB_ETCD_USERNAME")] etcd_username: Option<String>,
    #[arg(long, env = "SIMPLEDB_ETCD_PASSWORD")] etcd_password: Option<String>,
    #[arg(long)] etcd_ca_cert: Option<String>,
    #[arg(long)] etcd_client_cert: Option<String>,
    #[arg(long)] etcd_client_key: Option<String>, } impl CoordArgs { fn to_etcd_config(&self, cell_id: &str) -> Result<EtcdConfig> {
        let endpoints = if self.etcd_endpoints.is_empty() { vec!["http://127.0.0.1:2379".into()] } else { self.etcd_endpoints.clone() };
        let tls = (self.etcd_ca_cert.is_some() || self.etcd_client_cert.is_some() || self.etcd_client_key.is_some()).then(|| ClientTlsConfig {
            ca_cert_path: self.etcd_ca_cert.clone(), client_cert_path: self.etcd_client_cert.clone(), client_key_path: self.etcd_client_key.clone(),
            }); Ok(EtcdConfig { endpoints, prefix: self.etcd_prefix.clone(), cell_id: cell_id.into(),
            mode: match self.etcd_mode { EtcdModeArg::Full => EtcdCoordMode::Full, EtcdModeArg::LeaseOnly => EtcdCoordMode::LeaseOnly },
            username: self.etcd_username.clone(), password: self.etcd_password.clone(), tls, ..EtcdConfig::default() }) }
    fn to_coordinator(&self, cell_id: &str) -> Result<CoordinatorConfig> {
        match self.coord_backend { CoordBackendArg::ObjectStore => Ok(CoordinatorConfig::ObjectStore), CoordBackendArg::Etcd => Ok(CoordinatorConfig::Etcd(self.to_etcd_config(cell_id)?)) }
        } }
#[derive(Args, Debug, Clone)]
struct ServerTlsArgs { #[arg(long)] tls_cert: Option<String>, #[arg(long)] tls_key: Option<String>, #[arg(long)] tls_client_ca: Option<String> }
impl ServerTlsArgs { fn to_config(&self) -> Result<Option<TlsConfig>> { match (&self.tls_cert, &self.tls_key) {
            (Some(c), Some(k)) => Ok(Some(TlsConfig { cert_path: c.clone(), key_path: k.clone(), client_ca_path: self.tls_client_ca.clone() })),
            (None, None) => Ok(None), _ => bail!("both --tls-cert and --tls-key must be provided together"), } } }
#[derive(Args, Debug, Clone)]
struct ClientTlsArgs { #[arg(long)] tls_ca: Option<String>, #[arg(long)] tls_client_cert: Option<String>, #[arg(long)] tls_client_key: Option<String> }
impl ClientTlsArgs { fn to_config(&self) -> Option<ClientTlsConfig> {
        (self.tls_ca.is_some() || self.tls_client_cert.is_some() || self.tls_client_key.is_some()).then(|| ClientTlsConfig {
            ca_cert_path: self.tls_ca.clone(), client_cert_path: self.tls_client_cert.clone(), client_key_path: self.tls_client_key.clone(),
            }) } }
#[derive(Args, Debug, Clone)] struct HaArgs {
    #[arg(long, default_value_t = false)] ha_enabled: bool,
    #[arg(long, env = "SIMPLEDB_NODE_ID")] node_id: Option<String>,
    #[arg(long, env = "SIMPLEDB_ADVERTISE_URL")] advertise_url: Option<String>,
    #[arg(long)] lease_ttl_ms: Option<u64>,
    #[arg(long, default_value_t = false)] auto_promote: bool,
    #[arg(long, env = "SIMPLEDB_ROUTER_URL")] router_url: Option<String>,
    #[arg(long, env = "SIMPLEDB_ROUTER_ADMIN_TOKEN")] router_admin_token: Option<String>, }
impl HaArgs {
    fn merge_into(&self, base: Option<HaConfig>) -> Option<HaConfig> {
        let has_enable = self.ha_enabled || self.auto_promote;
        let mut cfg = match (base, has_enable) {
            (Some(b), _) => b,
            (None, true) => HaConfig { enabled: true, ..HaConfig::default() },
            (None, false) => return None,
        };
        if self.ha_enabled { cfg.enabled = true; }
        if self.auto_promote { cfg.enabled = true; cfg.auto_promote = true; }
        if let Some(ref id) = self.node_id { cfg.node_id = id.clone(); }
        if let Some(ref adv) = self.advertise_url { cfg.advertise_url = Some(adv.clone()); }
        if let Some(ttl) = self.lease_ttl_ms { cfg.lease_ttl_ms = ttl; }
        if let Some(ref rurl) = self.router_url { cfg.router_url = Some(rurl.clone()); }
        if let Some(ref rtok) = self.router_admin_token { cfg.router_admin_token = Some(rtok.clone()); }
        Some(cfg)
    }
}
#[derive(Args, Debug, Clone)] struct ObsArgs {
    #[arg(long)] audit_storage: Option<String>,
    #[arg(long)] audit_webhook: Option<String>,
    #[arg(long, env = "SIMPLEDB_AUDIT_WEBHOOK_SECRET")] audit_webhook_secret: Option<String>,
    #[arg(long)] otlp_logs_endpoint: Option<String>,
    #[arg(long)] otlp_traces_endpoint: Option<String>, } impl ObsArgs { fn to_audit_sink(&self) -> Result<Option<AuditSinkConfig>> {
        let object_store = self.audit_storage.as_deref().map(|u| ObjectStoreConfig::from_uri(u).map_err(|e| anyhow::anyhow!(e))).transpose()?;
        let cfg = AuditSinkConfig { object_store, webhook_url: self.audit_webhook.clone(), webhook_secret: self.audit_webhook_secret.clone(), otlp_logs_endpoint: self.otlp_logs_endpoint.clone(), ..AuditSinkConfig::default() };
        Ok(cfg.is_enabled().then_some(cfg)) } fn to_otel(&self, svc: &str) -> Option<OtelConfig> {
        self.otlp_traces_endpoint.as_ref().map(|ep| OtelConfig { otlp_traces_endpoint: Some(ep.clone()), service_name: svc.into(), ..OtelConfig::default() })
        } }
#[derive(Args, Debug, Clone)] struct NodeCommon {
    #[arg(long)] config: Option<String>,
    #[arg(long, env = "SIMPLEDB_STORAGE")] storage: Option<String>,
    #[arg(long, env = "SIMPLEDB_CELL_ID")] cell_id: Option<String>,
    #[arg(long)] cache_dir: Option<String>,
    #[arg(long, default_value_t = false)] auth_enabled: bool,
    #[arg(long)] slow_query_ms: Option<u64>,
    #[arg(long, env = "SIMPLEDB_COMPACTION_IO_LIMIT_BPS")] compaction_io_limit_bps: Option<u64>,
    #[command(flatten)] coord: CoordArgs,
    #[command(flatten)] tls: ServerTlsArgs,
    #[command(flatten)] ha: HaArgs,
    #[command(flatten)] obs: ObsArgs, } impl NodeCommon {
    fn resolve(&self, cli_gc_ms: Option<u64>, cli_tok: Option<String>, cli_ctls: Option<ClientTlsConfig>, svc: &str) -> Result<(String, StorageConfig, TxnConfig, AuthConfig, ServerOptions)> {
        let file = match &self.config { Some(p) => NodeFileConfig::load_from_json_file(p)?, None => NodeFileConfig::default() };
        let cell_id = self.cell_id.clone().or(file.cell_id).unwrap_or_else(|| "default".into());
        let mut scfg = file.storage.unwrap_or_else(|| StorageConfig { object_store: ObjectStoreConfig::LocalFs { root: "/tmp/simpledb".into() }, ..StorageConfig::default() });
        if let Some(ref uri) = self.storage { scfg.object_store = ObjectStoreConfig::from_uri(uri).map_err(|e| anyhow::anyhow!(e))?; }
        if let Some(gc) = cli_gc_ms { scfg.group_commit_interval_ms = gc; }
        if let Some(ref dir) = self.cache_dir { scfg.local_disk_cache_dir = Some(dir.clone()); }
        if let Some(bps) = self.compaction_io_limit_bps { scfg.compaction_io_limit_bytes_per_sec = bps; }
        if self.coord.coord_backend != CoordBackendArg::ObjectStore { scfg.coordinator = self.coord.to_coordinator(&cell_id)?; }
        let mut auth_cfg = file.auth.unwrap_or_default(); if self.auth_enabled { auth_cfg.auth_enabled = true; }
        if let Some(tok) = cli_tok { auth_cfg.admin_token = Some(tok); } let mut diagnostics = file.diagnostics.unwrap_or_default();
        if let Some(ms) = self.slow_query_ms { diagnostics.slow_query_threshold_ms = ms; }
        let ha = self.ha.merge_into(file.ha);
        if scfg.local_append_wal && (ha.as_ref().is_some_and(|h| h.enabled) || svc != "simpledb-primary") {
            bail!("local append WAL requires a private primary without HA");
        }
        let opts = ServerOptions {
            tls: self.tls.to_config()?.or(file.tls), client_tls: cli_ctls.or(file.client_tls), diagnostics,
            ha, audit_sink: self.obs.to_audit_sink()?.or(file.audit_sink), otel: self.obs.to_otel(svc).or(file.otel),
            oidc: file.oidc,
            }; Ok((cell_id, scfg, file.txn.unwrap_or_default(), auth_cfg, opts)) } }
#[derive(Subcommand, Debug)] enum Command {
    /// Run a dedicated, mutually authenticated voter for the replicated WAL.
    WalVoter {
        #[arg(long)] listen: SocketAddr,
        #[arg(long)] directory: std::path::PathBuf,
        #[arg(long)] tls_cert: String,
        #[arg(long)] tls_key: String,
        #[arg(long)] tls_client_ca: String,
    },
    Primary { #[arg(long, default_value = "127.0.0.1:8080")] listen: SocketAddr, #[command(flatten)] common: NodeCommon, #[arg(long)] group_commit_ms: Option<u64>, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String> },
    Replica { #[arg(long, default_value = "127.0.0.1:8081")] listen: SocketAddr, #[command(flatten)] common: NodeCommon, #[arg(long)] primary_url: Option<String>, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[command(flatten)] upstream_tls: ClientTlsArgs },
    Router {
        #[arg(long, default_value = "127.0.0.1:8000")] listen: SocketAddr, #[arg(long)] primary: String, #[arg(long, value_delimiter = ',')] replicas: Vec<String>,
        #[arg(long, env = "SIMPLEDB_CELL_ID", default_value = "default")] cell_id: String, #[arg(long, default_value_t = false)] auth_enabled: bool, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>, #[arg(long, env = "SIMPLEDB_HA_STORAGE")] ha_storage: Option<String>,
        #[arg(long, env = "SIMPLEDB_TOPOLOGY_STORAGE")] topology_storage: Option<String>, #[arg(long)] otlp_traces_endpoint: Option<String>,
        #[command(flatten)] coord: CoordArgs, #[command(flatten)] tls: ServerTlsArgs, #[command(flatten)] upstream_tls: ClientTlsArgs, },
    Standalone {
        #[arg(long, default_value = "127.0.0.1:8000")] listen: SocketAddr, #[arg(long, default_value = "file:///tmp/simpledb")] storage: String,
        #[arg(long, default_value_t = 2)] replicas: usize, #[arg(long, default_value_t = 5)] group_commit_ms: u64,
        #[arg(long, default_value_t = false)] auth_enabled: bool, #[arg(long, env = "SIMPLEDB_ADMIN_TOKEN")] admin_token: Option<String>,
        #[arg(long, default_value_t = 100)] slow_query_ms: u64, #[command(flatten)] tls: ServerTlsArgs, },
    Pitr { #[arg(long)] source: String, #[arg(long)] target: String, #[arg(long, default_value = "default")] cell_id: String, #[arg(long)] to_lsn: Option<u64>, #[arg(long)] to_time: Option<String>, #[command(flatten)] coord: CoordArgs },
    /// Convert a stopped private append-WAL volume to the legacy per-segment directory.
    WalExport { #[arg(long)] storage: String },
    CoordBootstrap { #[arg(long)] storage: String, #[arg(long, default_value = "default")] cell_id: String, #[arg(long, default_value_t = false)] force: bool, #[command(flatten)] coord: CoordArgs },
    BenchInproc { #[arg(long, default_value = "memory://")] storage: String, #[arg(long, default_value_t = 500)] rows: usize, #[arg(long, default_value_t = 20_000)] iters: usize },
    }
fn storage_cfg(uri: &str, group_commit_ms: u64) -> Result<StorageConfig> {
    Ok(StorageConfig { object_store: ObjectStoreConfig::from_uri(uri).map_err(|e| anyhow::anyhow!(e))?, group_commit_interval_ms: group_commit_ms, ..StorageConfig::default() })
    }
fn validate_standalone_storage(scfg: &StorageConfig, replicas: usize) -> Result<()> {
    if matches!(scfg.object_store, ObjectStoreConfig::Memory) && replicas > 0 {
        bail!("standalone mode with memory:// storage cannot run with --replicas {replicas} (each node would use an isolated in-memory store); pass --replicas 0 or use a shared file:///... / s3://... storage URI");
    }
    Ok(())
}
fn parse_uri(u: Option<&str>) -> Result<Option<ObjectStoreConfig>> { u.map(|s| ObjectStoreConfig::from_uri(s).map_err(|e| anyhow::anyhow!(e))).transpose() }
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
            Ok(mut sig) => { let _ = sig.recv().await; }
            Err(e) => {
                tracing::error!("failed to install SIGTERM handler: {e}");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => tracing::info!("received SIGINT — initiating graceful shutdown"),
        () = terminate => tracing::info!("received SIGTERM — initiating graceful shutdown"),
    }
}
#[tokio::main] async fn main() -> Result<()> {
    tracing_subscriber::fmt().with_env_filter(EnvFilter::from_default_env().add_directive("info".parse()?)).init();
    match Cli::parse().command {
        Command::WalVoter { listen, directory, tls_cert, tls_key, tls_client_ca } => {
            let tls = simpledb_server::tls::build_tls_acceptor(&TlsConfig {
                cert_path: tls_cert, key_path: tls_key, client_ca_path: Some(tls_client_ca),
            })?;
            simpledb_storage::wal_voter::serve(listen, &directory, tls).await?;
        }
        Command::WalExport { storage } => {
            let ObjectStoreConfig::LocalFs { root } = ObjectStoreConfig::from_uri(&storage).map_err(anyhow::Error::msg)? else { bail!("wal-export requires a local file:// volume"); };
            simpledb_storage::ObjectStoreClient::export_local_wal(std::path::Path::new(&root))?;
        }
        Command::Primary { listen, common, group_commit_ms, admin_token } => {
            let (cell_id, scfg, txn_cfg, auth_cfg, opts) = common.resolve(group_commit_ms, admin_token, None, "simpledb-primary")?;
            let desc = format!("{:?}", scfg.object_store);
            let node = start_primary_node_with_options(listen, cell_id, scfg, txn_cfg, auth_cfg, opts).await?;
            tracing::info!("SimpleDB Primary listening on {} (storage={desc}, ui={}/ui)", node.url(), node.url());
            shutdown_signal().await; node.shutdown().await; }
        Command::Replica { listen, common, primary_url, admin_token, upstream_tls } => {
            let (cell_id, scfg, txn_cfg, auth_cfg, opts) = common.resolve(None, admin_token, upstream_tls.to_config(), "simpledb-replica")?;
            let desc = format!("{:?}", scfg.object_store);
            let node = start_replica_node_with_options(listen, cell_id, scfg, txn_cfg, auth_cfg, primary_url.clone(), opts).await?;
            tracing::info!("SimpleDB Replica listening on {} (storage={desc}, primary={primary_url:?}, ui={}/ui)", node.url(), node.url());
            shutdown_signal().await; node.shutdown().await; }
        Command::Router { listen, primary, replicas, cell_id, auth_enabled, admin_token, ha_storage, topology_storage, otlp_traces_endpoint, coord, tls, upstream_tls } => {
            let (ha_storage, topology_storage) = (parse_uri(ha_storage.as_deref())?, parse_uri(topology_storage.as_deref())?);
            let ha_coordinator = match coord.coord_backend { CoordBackendArg::Etcd => Some(coord.to_coordinator(&cell_id)?), CoordBackendArg::ObjectStore => ha_storage.as_ref().map(|_| CoordinatorConfig::ObjectStore) };
            let router = start_router_node_with_options(listen, primary.clone(), replicas.clone(), RouterOptions {
            tls: tls.to_config()?, upstream_tls: upstream_tls.to_config(), admin_token, auth_enabled, ha_storage, ha_coordinator, topology_storage,
            default_cell_id: Some(cell_id), otel: otlp_traces_endpoint.map(|ep| OtelConfig { otlp_traces_endpoint: Some(ep), service_name: "simpledb-router".into(), ..OtelConfig::default() }),
            }).await?;
            tracing::info!("SimpleDB Router listening on {} (primary={primary}, replicas={replicas:?}, ui={}/ui)", router.url(), router.url());
            shutdown_signal().await; router.shutdown().await; }
        Command::Standalone { listen, storage, replicas, group_commit_ms, auth_enabled, admin_token, slow_query_ms, tls } => {
            let scfg = storage_cfg(&storage, group_commit_ms)?;
            validate_standalone_storage(&scfg, replicas)?;
            let nopts = ServerOptions { diagnostics: DiagnosticsConfig { slow_query_threshold_ms: slow_query_ms, ..DiagnosticsConfig::default() }, ..ServerOptions::default() };
            let acfg = AuthConfig { auth_enabled, admin_token: admin_token.clone() };
            let primary = start_primary_node_with_options("127.0.0.1:0".parse()?, "default", scfg.clone(), TxnConfig::default(), acfg.clone(), nopts.clone()).await?;
            let (mut reps, mut rurls) = (Vec::with_capacity(replicas), Vec::with_capacity(replicas)); for _ in 0..replicas {
            let r = start_replica_node_with_options("127.0.0.1:0".parse()?, "default", scfg.clone(), TxnConfig::default(), acfg.clone(), Some(primary.url()), nopts.clone()).await?;
            rurls.push(r.url()); reps.push(r); }
            let router = start_router_node_with_options(listen, primary.url(), rurls, RouterOptions { tls: tls.to_config()?, admin_token, auth_enabled, ..RouterOptions::default() }).await?;
            let safe_storage = simpledb_common::config::redact_storage_uri(&storage);
            tracing::info!("SimpleDB Standalone ready at {} (1 Primary + {replicas} Replicas, storage={safe_storage}, ui={}/ui)", router.url(), router.url());
            shutdown_signal().await; router.shutdown().await; for r in reps { r.shutdown().await; } primary.shutdown().await; }
        Command::Pitr { source, target, cell_id, to_lsn, to_time, coord } => {
            let (src, dst) = (parse_uri(Some(&source))?.unwrap(), parse_uri(Some(&target))?.unwrap()); let pt = match (to_lsn, to_time) {
            (Some(lsn), _) => PitrTarget::Lsn(lsn),
            (None, Some(ts)) => PitrTarget::TimestampMs(match ts.parse() { Ok(v) => v, Err(_) => {
                let ms = chrono::DateTime::parse_from_rfc3339(&ts).map_err(|e| anyhow::anyhow!("invalid --to-time '{ts}': {e}"))?.timestamp_millis();
                u64::try_from(ms).map_err(|_| anyhow::anyhow!("--to-time '{ts}' precedes Unix epoch"))?
            } }),
            (None, None) => bail!("must provide either --to-lsn or --to-time"), };
            println!("{}", serde_json::to_string_pretty(&restore_pitr_with_coord(&src, &coord.to_coordinator(&cell_id)?, &dst, pt).await?)?);
            } Command::CoordBootstrap { storage, cell_id, force, coord } => {
            println!("{}", serde_json::to_string_pretty(&bootstrap_etcd_from_object_store(&parse_uri(Some(&storage))?.unwrap(), &coord.to_etcd_config(&cell_id)?, force).await?)?);
            } Command::BenchInproc { storage, rows, iters } => run_inproc_bench(&storage, rows, iters).await?, } Ok(()) }
async fn run_inproc_bench(storage: &str, rows: usize, iters: usize) -> Result<()> {
    let node = start_primary_node("127.0.0.1:0".parse()?, "bench", storage_cfg(storage, 2)?, TxnConfig::default(), AuthConfig::default()).await?;
    let (sql, t) = (node.state.sql(), TenantContext::default_tenant());
    let opts = |d| QueryRequestOpts { durability: d, ..QueryRequestOpts::default() };
    for ddl in ["CREATE TABLE kv (id BIGINT PRIMARY KEY, val VARCHAR(64), cnt BIGINT)", "CREATE TABLE ev (id BIGINT PRIMARY KEY, payload JSON NOT NULL)", "CREATE INDEX idx_ev ON ev (payload) USING INVERTED"] {
        sql.execute(&t, opts(Durability::Sync), ddl, &[]).await?; } let cities = ["Shanghai", "Beijing", "Tokyo", "London", "NYC"];
    for i in 1..=rows {
        sql.execute(&t, opts(Durability::Async), "INSERT INTO kv (id, val, cnt) VALUES (?, ?, 0)", &[Datum::Int64(i as i64), Datum::String(format!("v{i}"))]).await?;
        let doc = format!(r#"{{"user":{{"city":"{}","tier":"vip"}},"score":{},"tags":["rust","oltp"]}}"#, cities[i % 5], (i % 100) + 1);
        sql.execute(&t, opts(Durability::Async), "INSERT INTO ev (id, payload) VALUES (?, ?)", &[Datum::Int64(i as i64), Datum::String(doc)]).await?;
        } let _ = sql.execute(&t, opts(Durability::Sync), "SELECT id, val, cnt FROM kv WHERE id = ?", &[Datum::Int64(1)]).await?;
    let t0 = Instant::now();
    for i in 0..iters { sql.execute(&t, opts(Durability::Sync), "SELECT id, val, cnt FROM kv WHERE id = ?", &[Datum::Int64(((i % rows) + 1) as i64)]).await?; }
    let dt_sel = t0.elapsed(); sql.storage().compact_now(0).await?;
    for i in 1..=rows { sql.execute(&t, opts(Durability::Sync), "SELECT id, val, cnt FROM kv WHERE id = ?", &[Datum::Int64(i as i64)]).await?; }
    let t1 = Instant::now();
    for i in 0..iters { sql.execute(&t, opts(Durability::Sync), "SELECT id, val, cnt FROM kv WHERE id = ?", &[Datum::Int64(((i % rows) + 1) as i64)]).await?; }
    let dt_sst = t1.elapsed(); let (t2, j_iters) = (Instant::now(), iters / 4);
    for i in 0..j_iters { sql.execute(&t, opts(Durability::Sync), "SELECT id, payload->>'$.user.city' FROM ev WHERE payload->>'$.user.city' = ? LIMIT 10", &[Datum::String(cities[i % 5].into())]).await?; }
    let dt_json = t2.elapsed(); let (t3, w_iters) = (Instant::now(), iters / 4);
    for i in 0..w_iters { sql.execute(&t, opts(Durability::Async), "UPDATE kv SET cnt = cnt + 1 WHERE id = ?", &[Datum::Int64(((i % rows) + 1) as i64)]).await?; }
    let dt_upd = t3.elapsed(); sql.execute(&t, opts(Durability::Sync), "CREATE TABLE win_t (id BIGINT PRIMARY KEY, v BIGINT)", &[]).await?;
    for cs in (1..=2000usize).step_by(200) {
        let vals: Vec<_> = (cs..(cs + 200).min(2001)).map(|i| format!("({i}, {})", (i * 37) % 1000)).collect();
        sql.execute(&t, opts(Durability::Async), &format!("INSERT INTO win_t VALUES {}", vals.join(",")), &[]).await?; }
    let t4 = Instant::now();
    for _ in 0..5 { sql.execute(&t, opts(Durability::Sync), "SELECT id, MAX(v) OVER (ORDER BY id ROWS BETWEEN 500 PRECEDING AND CURRENT ROW) FROM win_t", &[]).await?; }
    let dt_win = t4.elapsed(); sql.execute(&t, opts(Durability::Sync), "CREATE TABLE fk_p (id BIGINT PRIMARY KEY)", &[]).await?;
    sql.execute(&t, opts(Durability::Sync), "CREATE TABLE fk_c (id BIGINT PRIMARY KEY, pid BIGINT, INDEX idx_pid (pid), FOREIGN KEY (pid) REFERENCES fk_p(id) ON DELETE CASCADE)", &[]).await?;
    for cs in (1..=500usize).step_by(100) { let vals: Vec<_> = (cs..(cs + 100).min(501)).map(|i| format!("({i})")).collect();
        sql.execute(&t, opts(Durability::Async), &format!("INSERT INTO fk_p VALUES {}", vals.join(",")), &[]).await?; }
    for cs in (1..=3000usize).step_by(200) {
        let vals: Vec<_> = (cs..(cs + 200).min(3001)).map(|i| format!("({i}, {})", (i % 400) + 1)).collect();
        sql.execute(&t, opts(Durability::Async), &format!("INSERT INTO fk_c VALUES {}", vals.join(",")), &[]).await?; }
    let t5 = Instant::now();
    for id in 401..=500i64 { sql.execute(&t, opts(Durability::Async), "DELETE FROM fk_p WHERE id = ?", &[Datum::Int64(id)]).await?; }
    let dt_fk = t5.elapsed();
    let schema_str = r#"{"type":"object","required":["name","age","tags"],"properties":{"name":{"type":"string","minLength":1},"age":{"type":"integer","minimum":0,"maximum":150},"tags":{"type":"array","uniqueItems":true,"items":{"type":"string"}}}}"#;
    let doc_str = r#"{"name":"alice","age":30,"tags":["rust","db","oltp","cloud","s3"]}"#; let t6 = Instant::now();
    for _ in 0..2000 { sql.execute(&t, opts(Durability::Sync), "SELECT JSON_SCHEMA_VALID(?, ?)", &[Datum::String(schema_str.into()), Datum::String(doc_str.into())]).await?; }
    let dt_js = t6.elapsed();
    sql.execute(&t, opts(Durability::Sync), "CREATE TABLE big_j (id BIGINT PRIMARY KEY, doc JSON NOT NULL)", &[]).await?;
    let mut pairs = vec![r#""city":"Shanghai""#.to_string()];
    for k in 0..300 { pairs.push(format!(r#""k{k:03}":"padding_value_for_benchmark_{k:03}""#)); }
    sql.execute(&t, opts(Durability::Sync), "INSERT INTO big_j VALUES (1, ?)", &[Datum::String(format!("{{{}}}", pairs.join(",")))]).await?;
    let t7 = Instant::now();
    for _ in 0..2000 { sql.execute(&t, opts(Durability::Sync), "SELECT doc->>'$.city' FROM big_j WHERE id = 1", &[]).await?; }
    let dt_bigj = t7.elapsed(); let spill_dir = std::env::temp_dir().join(format!("sdb_spill_bench_{}", std::process::id()));
    let _ = std::fs::create_dir_all(&spill_dir);
    let spill_node = start_primary_node("127.0.0.1:0".parse()?, "spill", storage_cfg(storage, 2)?, TxnConfig { write_buffer_spill_threshold_bytes: 4096, spill_dir: Some(spill_dir.to_string_lossy().into()), ..TxnConfig::default() }, AuthConfig::default()).await?;
    let spill_sql = spill_node.state.sql();
    let (tok, _) = spill_sql.txn_manager().begin(&t, simpledb_common::IsolationLevel::RepeatableRead, false)?;
    let tx_arc = spill_sql.txn_manager().get_tx(t.tenant_id, tok.tx_id).await?; let t8 = Instant::now(); {
        let (mut guard, payload) = (tx_arc.lock().await, bytes::Bytes::from(vec![b'x'; 256]));
        for i in 0..2000u64 { guard.write_buffer.insert(bytes::Bytes::from(format!("k{i:06}")), Some(payload.clone()))?; } }
    let dt_spill = t8.elapsed(); let _ = spill_sql.txn_manager().rollback(t.tenant_id, tok.tx_id).await; spill_node.shutdown().await;
    let _ = std::fs::remove_dir_all(&spill_dir);
    sql.execute(&t, opts(Durability::Sync), "CREATE TABLE sub_a (id BIGINT PRIMARY KEY, v BIGINT)", &[]).await?;
    sql.execute(&t, opts(Durability::Sync), "CREATE TABLE sub_b (id BIGINT PRIMARY KEY, tag BIGINT)", &[]).await?;
    for cs in (1..=1000usize).step_by(200) { let va: Vec<_> = (cs..(cs + 200).min(1001)).map(|i| format!("({i}, {i})")).collect();
        let vb: Vec<_> = (cs..(cs + 200).min(1001)).map(|i| format!("({i}, {})", i % 2)).collect();
        sql.execute(&t, opts(Durability::Async), &format!("INSERT INTO sub_a VALUES {}", va.join(",")), &[]).await?;
        sql.execute(&t, opts(Durability::Async), &format!("INSERT INTO sub_b VALUES {}", vb.join(",")), &[]).await?; }
    let t9 = Instant::now();
    for _ in 0..50 { sql.execute(&t, opts(Durability::Sync), "SELECT COUNT(*) FROM sub_a WHERE id IN (SELECT id FROM sub_b WHERE tag = 1)", &[]).await?; }
    let dt_sub = t9.elapsed(); let t10 = Instant::now();
    for _ in 0..2000 { sql.execute(&t, opts(Durability::Sync), "SELECT MIN(id), MAX(id) FROM win_t", &[]).await?; }
    let dt_mm = t10.elapsed(); println!("=== SimpleDB In-Process Micro-Bench (storage={storage}, rows={rows}) ===");
    println!("Point SELECT (MemTable FastPlan): {:.0} ops/s ({:.2} us/op)", iters as f64 / dt_sel.as_secs_f64(), dt_sel.as_secs_f64() * 1e6 / iters as f64);
    println!("Point SELECT (L1 Decoded SST):    {:.0} ops/s ({:.2} us/op)", iters as f64 / dt_sst.as_secs_f64(), dt_sst.as_secs_f64() * 1e6 / iters as f64);
    println!("JSON Inverted LIMIT 10:           {:.0} ops/s ({:.2} us/op)", j_iters as f64 / dt_json.as_secs_f64(), dt_json.as_secs_f64() * 1e6 / j_iters as f64);
    println!("Point UPDATE (Durability=Async):  {:.0} ops/s ({:.2} us/op)", w_iters as f64 / dt_upd.as_secs_f64(), dt_upd.as_secs_f64() * 1e6 / w_iters as f64);
    println!("Window MAX (2000r, w=500):        {:.1} qps ({:.2} ms/q)", 5.0 / dt_win.as_secs_f64(), dt_win.as_secs_f64() * 1e3 / 5.0);
    println!("FK DELETE (3000 indexed kids):    {:.1} ops/s ({:.2} ms/op)", 100.0 / dt_fk.as_secs_f64(), dt_fk.as_secs_f64() * 1e3 / 100.0);
    println!("JSON_SCHEMA_VALID (2000 evals):   {:.0} ops/s ({:.2} us/op)", 2000.0 / dt_js.as_secs_f64(), dt_js.as_secs_f64() * 1e6 / 2000.0);
    println!("16KB JSONB point extract:         {:.0} ops/s ({:.2} us/op)", 2000.0 / dt_bigj.as_secs_f64(), dt_bigj.as_secs_f64() * 1e6 / 2000.0);
    println!("Spill-to-Disk 2000-key tx:        {:.2} ms ({:.2} us/key)", dt_spill.as_secs_f64() * 1e3, dt_spill.as_secs_f64() * 1e6 / 2000.0);
    println!("Uncorrelated IN (1000x1000):      {:.1} qps ({:.2} ms/q)", 50.0 / dt_sub.as_secs_f64(), dt_sub.as_secs_f64() * 1e3 / 50.0);
    println!("Index MIN/MAX (2000r O(1) seek):  {:.0} qps ({:.2} us/q)", 2000.0 / dt_mm.as_secs_f64(), dt_mm.as_secs_f64() * 1e6 / 2000.0);
    node.shutdown().await; Ok(()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_v20_standalone_memory_replicas_validation() {
        let mem = storage_cfg("memory://", 5).unwrap();
        assert!(validate_standalone_storage(&mem, 2).is_err(), "memory:// with replicas > 0 must be rejected");
        assert!(validate_standalone_storage(&mem, 0).is_ok(), "memory:// with replicas == 0 must succeed");
        let fs = storage_cfg("file:///tmp/simpledb_v20_test", 5).unwrap();
        assert!(validate_standalone_storage(&fs, 2).is_ok(), "file:// with replicas > 0 must succeed");
    }

    #[test]
    fn test_v20_ha_cli_flags_preserve_file_ha_config() {
        let dir = std::env::temp_dir().join(format!("smdb_v20_cfg_{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("node.json");
        std::fs::write(
            &cfg_path,
            serde_json::json!({
                "cell_id": "cell-x",
                "ha": {
                    "enabled": false,
                    "node_id": "file-node-1",
                    "advertise_url": "http://10.0.0.1:8080",
                    "lease_ttl_ms": 9500,
                    "auto_promote": false,
                    "router_url": "http://10.0.0.9:8000",
                    "router_admin_token": "file-router-tok"
                }
            })
            .to_string(),
        )
        .unwrap();

        let cli = Cli::try_parse_from([
            "simpledb",
            "primary",
            "--config",
            cfg_path.to_str().unwrap(),
            "--ha-enabled",
            "--auto-promote",
        ])
        .unwrap();
        let Command::Primary { common, .. } = cli.command else { panic!("expected Primary") };
        let (_cell, _scfg, _tcfg, _acfg, opts) = common.resolve(None, None, None, "simpledb-primary").unwrap();
        let ha = opts.ha.expect("merged HaConfig must be present");
        assert!(ha.enabled);
        assert!(ha.auto_promote);
        assert_eq!(ha.node_id, "file-node-1");
        assert_eq!(ha.advertise_url.as_deref(), Some("http://10.0.0.1:8080"));
        assert_eq!(ha.lease_ttl_ms, 9500);
        assert_eq!(ha.router_url.as_deref(), Some("http://10.0.0.9:8000"));
        assert_eq!(ha.router_admin_token.as_deref(), Some("file-router-tok"));

        let _ = std::fs::remove_dir_all(&dir);
    }
}
