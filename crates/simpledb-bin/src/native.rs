use anyhow::Result;
use clap::{Args, Parser, Subcommand};
use simpledb_catalog::native::membership::{Automation, Intent, Request, Switch};
use simpledb_common::{config::TlsConfig, native::ClusterSpec};
use simpledb_server::native::{
    self,
    membership::{Administration, administer},
};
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
#[derive(Subcommand)]
enum ClusterOp {
    ValidateNative {
        #[arg(long)]
        file: PathBuf,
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
                ClusterOp::Membership { peer, action } => {
                    let (_, net) = peer.network()?;
                    let cmd = match action {
                        Membership::Pause(op) => op.set(true),
                        Membership::Resume(op) => op.set(false),
                        Membership::Status { job_id } => Administration::Status(job_id),
                        Membership::Join { op, member } => {
                            op.request(Intent::Join(serde_json::from_slice(&fs::read(member)?)?))
                        }
                        Membership::Drain { op, target } => op.request(Intent::Drain(target)),
                        Membership::Cancel { job_id, revision } => Administration::Cancel {
                            job: job_id,
                            revision,
                        },
                    };
                    serde_json::to_value(administer(&net, cmd).await?)?
                }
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
        }
        Command::Server {
            peer,
            store,
            bootstrap,
            join,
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
