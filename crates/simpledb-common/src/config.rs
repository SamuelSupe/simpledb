use serde::{Deserialize, Serialize};
use crate::{DbError, DbResult};

macro_rules! def_cfg {
    ($(#[$m:meta])* pub struct $n:ident { $( $(#[$fm:meta])* pub $f:ident : $t:ty = $d:expr ),* $(,)? }) => {
        $(#[$m])* #[derive(Debug, Clone, Serialize, Deserialize)] #[serde(default)]
        pub struct $n { $( $(#[$fm])* pub $f: $t ),* }
        impl Default for $n { fn default() -> Self { Self { $( $f: $d ),* } } }
    };
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config {
    pub bucket: String, pub prefix: String, pub region: String, pub endpoint: Option<String>,
    pub access_key_id: Option<String>, pub secret_access_key: Option<String>, pub enable_virtual_host_style: bool,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreConfig { Memory, LocalFs { root: String }, S3(S3Config) }
impl ObjectStoreConfig {
    pub fn from_uri(uri: &str) -> Result<Self, String> {
        if uri == "memory://" || uri == "memory" { return Ok(Self::Memory); }
        if let Some(root) = uri.strip_prefix("file://") { return Ok(Self::LocalFs { root: root.into() }); }
        if let Some(rest) = uri.strip_prefix("s3://") {
            let (bucket, prefix) = rest.split_once('/').unwrap_or((rest, ""));
            if bucket.is_empty() { return Err("s3:// URI must specify bucket".into()); }
            return Ok(Self::S3(S3Config {
                bucket: bucket.into(), prefix: prefix.trim_matches('/').into(),
                region: std::env::var("AWS_REGION").unwrap_or_else(|_| "us-east-1".into()),
                endpoint: std::env::var("AWS_ENDPOINT_URL").ok(),
                access_key_id: std::env::var("AWS_ACCESS_KEY_ID").ok(),
                secret_access_key: std::env::var("AWS_SECRET_ACCESS_KEY").ok(),
                enable_virtual_host_style: std::env::var("S3_VIRTUAL_HOST_STYLE").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
            }));
        }
        Err(format!("unsupported storage URI '{uri}' (expected memory://, file:///..., or s3://bucket/prefix)"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)] #[serde(rename_all = "snake_case")]
pub enum EtcdCoordMode { #[default] Full, LeaseOnly }

def_cfg! { pub struct EtcdConfig {
    pub endpoints: Vec<String> = vec!["http://127.0.0.1:2379".into()], pub prefix: String = "/simpledb".into(),
    pub cell_id: String = "default".into(), pub mode: EtcdCoordMode = EtcdCoordMode::Full,
    pub username: Option<String> = None, pub password: Option<String> = None, pub tls: Option<ClientTlsConfig> = None,
    pub connect_timeout_ms: u64 = 3_000, pub request_timeout_ms: u64 = 2_000, pub keep_alive_interval_ms: u64 = 1_000,
}}

#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(tag = "backend", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum CoordinatorConfig { #[default] ObjectStore, Etcd(EtcdConfig) }

def_cfg! { pub struct StorageConfig {
    pub object_store: ObjectStoreConfig = ObjectStoreConfig::Memory,
    pub group_commit_interval_ms: u64 = 5, pub group_commit_max_bytes: usize = 2 << 20, pub group_commit_tenant_max_bytes: usize = 1 << 20,
    pub memtable_size_bytes: usize = 16 << 20, pub max_imm_memtables: usize = 4, pub l0_compaction_trigger: usize = 4,
    pub l0_slowdown_trigger: usize = 12, pub l0_stop_trigger: usize = 20, pub sst_block_size_bytes: usize = 64 << 10,
    pub sst_small_whole_read_bytes: usize = 256 << 10, pub bloom_bits_per_key: usize = 10, pub block_cache_bytes: u64 = 256 << 20,
    pub local_disk_cache_dir: Option<String> = None, pub wal_ring_buffer_bytes: usize = 64 << 20, pub gc_grace_period_secs: u64 = 300,
    pub replica_poll_interval_ms: u64 = 50, pub replica_lsn_wait_timeout_ms: u64 = 250, pub blob_inline_threshold_bytes: usize = 4096,
    #[serde(default)] pub coordinator: CoordinatorConfig = CoordinatorConfig::ObjectStore,
}}

def_cfg! { pub struct TxnConfig {
    pub lock_wait_timeout_ms: u64 = 5_000, pub interactive_tx_idle_ttl_secs: u64 = 30, pub idempotency_ttl_secs: u64 = 600,
    pub write_buffer_spill_threshold_bytes: usize = 16 << 20, pub spill_dir: Option<String> = None,
}}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)]
pub struct AuthConfig { pub auth_enabled: bool, pub admin_token: Option<String> }
def_cfg! { pub struct DiagnosticsConfig { pub slow_query_threshold_ms: u64 = 100, pub max_slow_queries: usize = 256, pub max_audit_events: usize = 512 }}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)]
pub struct TlsConfig { pub cert_path: String, pub key_path: String, pub client_ca_path: Option<String> }
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)]
pub struct ClientTlsConfig { pub ca_cert_path: Option<String>, pub client_cert_path: Option<String>, pub client_key_path: Option<String> }
pub type ClientTlsPemParts = (Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>)>);
impl ClientTlsConfig {
    pub fn load_pem_parts(&self) -> DbResult<ClientTlsPemParts> {
        let rd = |l, p: &str| std::fs::read(p).map_err(|e| DbError::Internal(format!("read {l} '{p}': {e}")));
        let ca = self.ca_cert_path.as_deref().map(|p| rd("CA", p)).transpose()?;
        let id = match (&self.client_cert_path, &self.client_key_path) { (Some(c), Some(k)) => Some((rd("client cert", c)?, rd("client key", k)?)), _ => None };
        Ok((ca, id))
    }
}
def_cfg! { pub struct HaConfig {
    pub enabled: bool = false, pub node_id: String = crate::short_id("node-", 8), pub advertise_url: Option<String> = None,
    pub lease_ttl_ms: u64 = 3_000, pub auto_promote: bool = false, pub router_url: Option<String> = None, pub router_admin_token: Option<String> = None,
}}
def_cfg! { pub struct AuditSinkConfig {
    pub object_store: Option<ObjectStoreConfig> = None, pub object_store_prefix: String = "audit".into(),
    pub webhook_url: Option<String> = None, pub webhook_secret: Option<String> = None,
    pub otlp_logs_endpoint: Option<String> = None, pub flush_interval_ms: u64 = 2_000, pub batch_size: usize = 256,
}}
impl AuditSinkConfig { pub fn is_enabled(&self) -> bool { self.object_store.is_some() || self.webhook_url.is_some() || self.otlp_logs_endpoint.is_some() } }
def_cfg! { pub struct OtelConfig { pub otlp_traces_endpoint: Option<String> = None, pub service_name: String = "simpledb".into(), pub flush_interval_ms: u64 = 1_000 }}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeFileConfig {
    pub cell_id: Option<String>,
    pub storage: Option<StorageConfig>,
    pub txn: Option<TxnConfig>,
    pub auth: Option<AuthConfig>,
    pub diagnostics: Option<DiagnosticsConfig>,
    pub ha: Option<HaConfig>,
    pub audit_sink: Option<AuditSinkConfig>,
    pub otel: Option<OtelConfig>,
    pub tls: Option<TlsConfig>,
    pub client_tls: Option<ClientTlsConfig>,
}

impl NodeFileConfig {
    pub fn load_from_json_file(path: &str) -> DbResult<Self> {
        let raw = std::fs::read_to_string(path)
            .map_err(|e| DbError::Internal(format!("read config file '{path}': {e}")))?;
        serde_json::from_str(&raw)
            .map_err(|e| DbError::SemanticError(format!("invalid JSON config '{path}': {e}")))
    }
}
