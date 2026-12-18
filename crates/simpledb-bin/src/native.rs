use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use simpledb_common::{config::TlsConfig, native::ClusterSpec};
use simpledb_server::native;
use std::{fs, net::SocketAddr, path::PathBuf, sync::Arc};

#[derive(Parser)]
#[command(name = "simpledb", version, about = "SimpleDB native Multi-Raft")]
struct Native {
    #[command(subcommand)]
    command: Command,
}
#[derive(Subcommand)]
enum Command {
    Server {
        #[command(flatten)]
        peer: PeerOptions,
        #[arg(long)]
        store: PathBuf,
        #[arg(long)]
        bootstrap: bool,
        #[arg(long)]
        internal_bind: Option<SocketAddr>,
        #[arg(long)]
        sql_bind: Option<SocketAddr>,
        #[arg(long)]
        sql_tls: Option<PathBuf>,
        #[arg(long)]
        auth: Option<PathBuf>,
    },
    Cluster {
        #[command(subcommand)]
        operation: ClusterOp,
    },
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
}
impl PeerOptions {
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
#[derive(Subcommand)]
enum ClusterOp {
    ValidateNative {
        #[arg(long)]
        file: PathBuf,
    },
    NativeStatus(PeerOptions),
    /// Replay the source HEAD and check every object without changing anything.
    InspectArchive {
        #[arg(long)]
        source: String,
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
fn main() -> Result<()> {
    // Match the existing SQL frontend's recursion budget for nested subqueries.
    tokio::runtime::Builder::new_multi_thread()
        .thread_stack_size(8 << 20)
        .enable_all()
        .build()?
        .block_on(run())
}
async fn run() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Native::parse().command {
        Command::Cluster { operation } => {
            let out = match operation {
                ClusterOp::ValidateNative { file } => {
                    ClusterSpec::parse(&fs::read(file)?)?.summary()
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
                    serde_json::to_value(
                        native::restore_native(&source, spec, job_id, proof).await?,
                    )?
                }
                ClusterOp::RetireNative {
                    peer,
                    job_id,
                    timeout_secs,
                } => {
                    let (spec, key, tls) = peer.read()?;
                    let net = native::network(&spec, peer.node_id, &key, tls.as_ref())?;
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
                    let (spec, key, tls) = peer.read()?;
                    let net = native::network(&spec, peer.node_id, &key, tls.as_ref())?;
                    serde_json::to_value(native::inspect(&net, peer.node_id).await?)?
                }
            };
            println!("{}", serde_json::to_string_pretty(&out)?);
        }
        Command::Server {
            peer,
            store,
            bootstrap,
            internal_bind,
            sql_bind,
            sql_tls,
            auth,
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
            let service = native::start(native::Options {
                spec,
                node: peer.node_id,
                dir: store,
                bootstrap,
                internal_bind,
                key,
                tls,
            })
            .await?;
            tracing::info!(node = peer.node_id, "native internal listener started");
            let mut sql =
                simpledb_router::native::http::start(&service, sql_bind, public_tls, auth).await?;
            #[cfg(unix)]
            {
                let mut term =
                    tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
                tokio::select! {_=term.recv()=>{},_=tokio::signal::ctrl_c()=>{}, r=&mut sql=>{r??;anyhow::bail!("SQL listener stopped")}}
            }
            #[cfg(not(unix))]
            tokio::signal::ctrl_c().await?;
            service.shutdown().await;
            sql.await??;
        }
    }
    Ok(())
}
