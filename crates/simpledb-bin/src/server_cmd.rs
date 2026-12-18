//! Lifecycle of a managed multi-LS node with its own HTTP Router.
use super::*;
use simpledb_common::DbError;
use simpledb_router::fused::LocalAccess;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch, task::JoinHandle};

#[derive(Args, Debug)]
pub(super) struct ServerArgs {
    #[command(flatten)]
    router: RouterArgs,
    #[arg(long, env = "SIMPLEDB_NODE_ID")]
    node_id: String,
    #[arg(long, default_value = "127.0.0.1:8080")]
    internal_listen: SocketAddr,
    #[arg(long)]
    internal_tls_cert: Option<String>,
    #[arg(long)]
    internal_tls_key: Option<String>,
    #[arg(long)]
    internal_tls_client_ca: Option<String>,
    #[arg(long)]
    voter_tls_ca: Option<String>,
    #[arg(long)]
    voter_tls_client_cert: Option<String>,
    #[arg(long)]
    voter_tls_client_key: Option<String>,
    #[arg(long)]
    cache_dir: Option<String>,
    #[arg(long, default_value_t = 0)]
    l2_cache_bytes: u64,
    #[arg(long)]
    memory_limit_bytes: Option<u64>,
    #[arg(long)]
    worker_threads: Option<usize>,
    #[arg(long)]
    bg_threads: Option<usize>,
    /// Upper bound on local operations. Writes always use the network.
    #[arg(long, value_enum, default_value = "off")]
    local_ops: LocalOps,
    /// An optional file containing "off" or "read". Invalid content disables local calls.
    #[arg(long)]
    local_ops_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
enum LocalOps {
    Off,
    Read,
}

impl ServerArgs {
    pub(super) fn workers(&self) -> (Option<usize>, Option<usize>) {
        (self.worker_threads, self.bg_threads.or(Some(2)))
    }

    fn node_args(&self) -> Result<DataNodeArgs> {
        ensure!(
            self.router.managed_cluster.is_some(),
            "server requires --managed-cluster"
        );
        validate_router_args(&self.router)?;
        ensure!(
            self.router.listen.port() == 0 || self.router.listen != self.internal_listen,
            "SQL and internal listeners must be distinct"
        );
        ensure!(
            !self.router.listen.ip().is_unspecified()
                || self
                    .router
                    .advertise_url
                    .as_deref()
                    .is_some_and(|u| !u.trim().is_empty()),
            "server listening on a wildcard requires --advertise-url"
        );
        let mut memory = self.memory_limit_bytes;
        if let (Some(limit), Some(cap)) = (
            memory,
            simpledb_common::GlobalMemoryBudget::detect_cgroup_memory_limit(),
        ) {
            memory = Some(limit.min(cap));
        }
        let a = DataNodeArgs {
            listen: self.internal_listen,
            managed_cluster: self.router.managed_cluster.clone(),
            node_id: Some(self.node_id.clone()),
            storage: None,
            shards: None,
            cache_dir: self.cache_dir.clone(),
            l2_cache_bytes: self.l2_cache_bytes,
            memory_limit_bytes: memory,
            worker_threads: self.worker_threads,
            bg_threads: self.bg_threads,
            auth_enabled: self.router.auth_enabled,
            admin_token: self.router.admin_token.clone(),
            wal_voters: vec![],
            replicated_wal: false,
            coord: self.router.coord.clone(),
            tls: ServerTlsArgs {
                tls_cert: self.internal_tls_cert.clone(),
                tls_key: self.internal_tls_key.clone(),
                tls_client_ca: self.internal_tls_client_ca.clone(),
            },
            voter_tls: ClientTlsArgs {
                tls_ca: self.voter_tls_ca.clone(),
                tls_client_cert: self.voter_tls_client_cert.clone(),
                tls_client_key: self.voter_tls_client_key.clone(),
            },
        };
        validate_datanode_args(&a)?;
        a.tls.to_config()?;
        Ok(a)
    }
}

pub(super) struct ManagedNode {
    pub dn: simpledb_server::RunningDataNode,
    pub registration: managed_node::Registration,
    pub rec_tx: watch::Sender<bool>,
    pub rec_handle: JoinHandle<()>,
}

impl ManagedNode {
    pub async fn shutdown(self) {
        let _ = self.rec_tx.send(true);
        let _ = self.rec_handle.await;
        self.dn.shutdown().await;
        self.registration.close().await;
    }
}

async fn read_enabled(max: LocalOps, path: Option<&Path>) -> Result<bool> {
    let Some(path) = path else {
        return Ok(max == LocalOps::Read);
    };
    let text = tokio::fs::read_to_string(path).await?;
    match text.trim() {
        "off" => Ok(false),
        "read" => Ok(max == LocalOps::Read),
        _ => bail!("invalid --local-ops-file content"),
    }
}

async fn serve(
    listener: std::net::TcpListener,
    opts: RouterOptions,
    local: Arc<LocalAccess>,
    max: LocalOps,
    path: Option<PathBuf>,
) -> Result<()> {
    let signal = shutdown_signal();
    tokio::pin!(signal);
    let mut delay = Duration::from_millis(250);
    let router = loop {
        let start = simpledb_router::proxy::start_router_on(
            TcpListener::from_std(listener.try_clone()?)?,
            String::new(),
            vec![],
            opts.clone(),
            Some(local.clone()),
        );
        let result = tokio::select! { _ = &mut signal => return Ok(()), r = start => r };
        match result {
            Ok(router) => break router,
            Err(
                e @ (DbError::ServerBusy(_) | DbError::WriterFenced | DbError::TsoUnavailable(_)),
            ) => {
                tracing::warn!(%e, "waiting for managed Router bootstrap");
                tokio::select! { _ = &mut signal => return Ok(()), _ = tokio::time::sleep(delay) => {} }
                delay = (delay * 2).min(Duration::from_secs(5));
            }
            Err(e) => return Err(e.into()),
        }
    };
    drop(listener);
    tracing::info!(sql=%router.url(), "managed Router started");
    let mut poll = tokio::time::interval(Duration::from_secs(1));
    let mut invalid = false;
    loop {
        tokio::select! {
            biased;
            _ = &mut signal => break,
            _ = poll.tick() => {
                let next = read_enabled(max, path.as_deref()).await;
                if let Err(ref e) = next && !invalid {
                    tracing::warn!(%e, "local dispatch disabled");
                }
                invalid = next.is_err();
                local.set_read(next.unwrap_or(false));
            }
        }
    }
    local.begin_drain();
    let drain = async {
        while !local.idle()
            || router
                .state
                .dist
                .as_ref()
                .is_some_and(|d| !d.sessions.is_empty())
        {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    let drained = tokio::time::timeout(Duration::from_secs(40), drain)
        .await
        .is_ok();
    tokio::time::timeout(Duration::from_secs(15), router.shutdown())
        .await
        .map_err(|_| anyhow::anyhow!("Router shutdown timed out, verify pending transactions"))?;
    ensure!(
        drained,
        "Router drain timed out, reconcile unfinished requests"
    );
    Ok(())
}

pub(super) async fn run(
    mut a: ServerArgs,
    bg: Option<tokio::runtime::Handle>,
    sql: tokio::runtime::Handle,
) -> Result<()> {
    ensure!(a.local_ops == LocalOps::Off, "local reads not enabled in this build");
    a.router.distributed = true;
    let node_args = a.node_args()?;
    let listener = std::net::TcpListener::bind(a.router.listen)?;
    listener.set_nonblocking(true)?;
    let internal = TcpListener::bind(a.internal_listen).await?;
    let opts = managed_router_options(a.router).await?;
    let spec = opts.managed_cluster.as_ref().expect("managed Router");
    let node_spec = spec
        .node(&a.node_id)
        .ok_or_else(|| anyhow::anyhow!("node not in managed cluster"))?;
    if let Some(u) = &opts.advertise_url {
        ensure!(
            u.trim_end_matches('/') != node_spec.origin.trim_end_matches('/'),
            "Router cannot advertise the DataNode origin"
        );
    }
    let node = start_managed_node(node_args, bg, internal).await?;
    let local = LocalAccess::new(&node.dn.state);
    let result = sql
        .spawn(serve(listener, opts, local, a.local_ops, a.local_ops_file))
        .await;
    tokio::time::timeout(Duration::from_secs(60), node.shutdown())
        .await
        .map_err(|_| anyhow::anyhow!("managed node drain timed out, verify WAL recovery"))?;
    result?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn file_only_narrows_local_access() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ops");
        assert!(read_enabled(LocalOps::Read, Some(&file)).await.is_err());
        for (text, expected) in [("read\n", true), ("off", false), ("read,txn", false)] {
            std::fs::write(&file, text).unwrap();
            assert_eq!(
                read_enabled(LocalOps::Read, Some(&file))
                    .await
                    .unwrap_or(false),
                expected
            );
            assert!(
                !read_enabled(LocalOps::Off, Some(&file))
                    .await
                    .unwrap_or(false)
            );
        }
    }

    #[test]
    fn server_requires_an_unambiguous_managed_node() {
        let parse = |args: &[&str]| {
            let cli = Cli::try_parse_from(
                [
                    "simpledb",
                    "server",
                    "--node-id",
                    "dn-0",
                    "--coord-backend",
                    "etcd",
                ]
                .into_iter()
                .chain(args.iter().copied()),
            )
            .unwrap();
            let Command::Server(a) = cli.command else {
                unreachable!()
            };
            a.node_args()
        };
        assert!(parse(&["--managed-cluster", "prod"]).is_ok());
        assert!(parse(&["--managed-cluster", "prod", "--listen", "127.0.0.1:8080"]).is_err());
        assert!(parse(&["--managed-cluster", "prod", "--primary", "http://localhost"]).is_err());
        assert!(parse(&["--managed-cluster", "prod", "--etcd-mode", "lease-only"]).is_err());
    }
}
