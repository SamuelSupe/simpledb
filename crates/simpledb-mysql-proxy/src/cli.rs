use crate::{config::MysqlProxyConfig, start_mysql_proxy};
use anyhow::{Result, bail};
use clap::Args;
use serde::de::DeserializeOwned;
use simpledb_common::{Durability, ReadPreference, config::TlsConfig};
use std::net::SocketAddr;

fn parse_enum<T: DeserializeOwned>(s: &str) -> Result<T, String> {
    let v = serde_json::Value::String(s.to_ascii_lowercase().replace('-', "_"));
    serde_json::from_value(v).map_err(|_| format!("invalid value '{s}'"))
}

#[derive(Args, Debug, Clone)]
pub struct MysqlProxyArgs {
    #[arg(long, env = "SIMPLEDB_MYSQL_CONFIG")]
    pub config: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_LISTEN")]
    pub listen: Option<SocketAddr>,
    #[arg(long, env = "SIMPLEDB_MYSQL_ADMIN_LISTEN")]
    pub admin_listen: Option<SocketAddr>,
    #[arg(long, env = "SIMPLEDB_MYSQL_UPSTREAM")]
    pub upstream: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_REPLICAS", value_delimiter = ',')]
    pub replicas: Vec<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_REQUIRE_NATIVE")]
    pub require_native: bool,
    #[arg(long, env = "SIMPLEDB_MYSQL_DEFAULT_TENANT")]
    pub default_tenant: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_DEFAULT_DATABASE")]
    pub default_database: Option<String>,
    #[arg(
        long,
        env = "SIMPLEDB_MYSQL_DEFAULT_USER_ALIASES",
        value_delimiter = ','
    )]
    pub default_user_aliases: Vec<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_READ_PREFERENCE", value_parser = parse_enum::<ReadPreference>)]
    pub read_preference: Option<ReadPreference>,
    #[arg(long, env = "SIMPLEDB_MYSQL_DURABILITY", value_parser = parse_enum::<Durability>)]
    pub durability: Option<Durability>,
    #[arg(long, env = "SIMPLEDB_MYSQL_USERS_FILE")]
    pub users_file: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_STATIC_USERS_ONLY")]
    pub static_users_only: bool,
    #[arg(long, env = "SIMPLEDB_MYSQL_RSA_PRIVATE_KEY")]
    pub rsa_private_key: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_TLS_CERT")]
    pub tls_cert: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_TLS_KEY")]
    pub tls_key: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_TLS_CLIENT_CA")]
    pub tls_client_ca: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_REQUIRE_TLS")]
    pub require_tls: bool,
    #[arg(long, env = "SIMPLEDB_MYSQL_ALLOW_CLEARTEXT_WITHOUT_TLS")]
    pub allow_cleartext_without_tls: bool,
    #[arg(long, env = "SIMPLEDB_MYSQL_UPSTREAM_TLS_CA", alias = "tls-ca")]
    pub upstream_tls_ca: Option<String>,
    #[arg(
        long,
        env = "SIMPLEDB_MYSQL_UPSTREAM_TLS_CLIENT_CERT",
        alias = "tls-client-cert"
    )]
    pub upstream_tls_client_cert: Option<String>,
    #[arg(
        long,
        env = "SIMPLEDB_MYSQL_UPSTREAM_TLS_CLIENT_KEY",
        alias = "tls-client-key"
    )]
    pub upstream_tls_client_key: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_MAX_CONNECTIONS")]
    pub max_connections: Option<u32>,
    #[arg(long, env = "SIMPLEDB_MYSQL_MAX_ALLOWED_PACKET")]
    pub max_allowed_packet: Option<usize>,
    #[arg(long, env = "SIMPLEDB_MYSQL_IDLE_TIMEOUT_SECS")]
    pub idle_timeout_secs: Option<u64>,
    #[arg(long, env = "SIMPLEDB_MYSQL_REQUEST_TIMEOUT_SECS")]
    pub request_timeout_secs: Option<u64>,
    #[arg(long, env = "SIMPLEDB_MYSQL_EAGER_SQL_SESSION")]
    pub eager_sql_session: bool,
    #[arg(long, env = "SIMPLEDB_MYSQL_LOCAL_INFILE")]
    pub local_infile: Option<bool>,
    #[arg(long, env = "SIMPLEDB_MYSQL_SLOW_QUERY_MS")]
    pub slow_query_ms: Option<u64>,
    #[arg(long, env = "SIMPLEDB_MYSQL_OTLP_TRACES_ENDPOINT")]
    pub otlp_traces_endpoint: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_OTEL_SERVICE_NAME")]
    pub otel_service_name: Option<String>,
    #[arg(long, env = "SIMPLEDB_MYSQL_OTEL_SAMPLE_RATIO")]
    pub otel_sample_ratio: Option<f64>,
}

macro_rules! set_opts {
    ($c:expr, $s:expr; val $($f:ident => $t:ident),*; opt $($of:ident => $ot:ident),*) => {
        $(if let Some(v) = $s.$f { $c.$t = v; })*
        $(if $s.$of.is_some() { $c.$ot = $s.$of; })*
    };
}

impl MysqlProxyArgs {
    pub fn into_config(self) -> Result<MysqlProxyConfig> {
        let mut c = self
            .config
            .as_deref()
            .map(MysqlProxyConfig::load_from_json_file)
            .transpose()?
            .unwrap_or_default();
        set_opts!(c, self;
            val listen => listen, upstream => upstream_url, default_tenant => default_tenant, default_database => default_database,
                read_preference => read_preference, durability => durability, max_connections => max_connections,
                max_allowed_packet => max_allowed_packet, idle_timeout_secs => idle_timeout_secs, request_timeout_secs => request_timeout_secs,
                slow_query_ms => slow_query_threshold_ms, otel_service_name => otel_service_name,
                otel_sample_ratio => otel_sample_ratio, local_infile => local_infile;
            opt admin_listen => admin_listen, users_file => users_file, rsa_private_key => rsa_private_key_path,
                otlp_traces_endpoint => otlp_traces_endpoint
        );
        if !self.replicas.is_empty() {
            c.replica_urls = self.replicas;
        }
        if !self.default_user_aliases.is_empty() {
            c.default_user_aliases = self.default_user_aliases;
        }
        if self.tls_cert.is_some() != self.tls_key.is_some() {
            bail!("both --tls-cert and --tls-key required");
        }
        if let (Some(cert_path), Some(key_path)) = (self.tls_cert, self.tls_key) {
            // Preserve any existing client_ca_path loaded from config file unless explicitly overridden.
            let existing_ca = c.tls.take().and_then(|t| t.client_ca_path);
            c.tls = Some(TlsConfig {
                cert_path,
                key_path,
                client_ca_path: self.tls_client_ca.or(existing_ca),
            });
        } else if let Some(ca) = self.tls_client_ca {
            let e = || anyhow::anyhow!("--tls-client-ca requires --tls-cert/--tls-key");
            c.tls.as_mut().ok_or_else(e)?.client_ca_path = Some(ca);
        }
        c.require_native |= self.require_native;
        c.static_users_only |= self.static_users_only;
        c.require_tls |= self.require_tls;
        c.allow_cleartext_without_tls |= self.allow_cleartext_without_tls;
        c.eager_sql_session |= self.eager_sql_session;
        let has_ut = self.upstream_tls_ca.is_some()
            || self.upstream_tls_client_cert.is_some()
            || self.upstream_tls_client_key.is_some();
        if has_ut {
            let mut u = c.upstream_tls.unwrap_or_default();
            set_opts!(u, self; val; opt upstream_tls_ca => ca_cert_path, upstream_tls_client_cert => client_cert_path, upstream_tls_client_key => client_key_path);
            c.upstream_tls = Some(u);
        }
        Ok(c)
    }
}

pub async fn run_mysql_proxy_cli(args: MysqlProxyArgs) -> Result<()> {
    let p = start_mysql_proxy(args.into_config()?).await?;
    tracing::info!(
        "MySQL Proxy on {} (tls={}, admin={:?})",
        p.addr,
        p.tls_enabled,
        p.admin_addr
    );
    #[cfg(unix)]
    {
        let mut s = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = s.recv() => {} }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    p.shutdown().await;
    Ok(())
}
