use anyhow::Result;
use clap::Parser;
use simpledb_mysql_proxy::cli::{MysqlProxyArgs, run_mysql_proxy_cli};

#[derive(Parser)]
#[command(
    name = "simpledb-mysql-proxy",
    version,
    about = "MySQL v10 proxy for SimpleDB"
)]
struct Cli {
    #[command(flatten)]
    args: MysqlProxyArgs,
}

#[tokio::main]
async fn main() -> Result<()> {
    let f = tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into());
    tracing_subscriber::fmt().with_env_filter(f).init();
    run_mysql_proxy_cli(Cli::parse().args).await
}
