use serde::{Deserialize, Serialize}; use crate::{DbError, DbResult};
macro_rules! def_cfg {
    ($(#[$m:meta])* pub struct $n:ident { $( $(#[$fm:meta])* pub $f:ident : $t:ty = $d:expr ),* $(,)? }) => {
        $(#[$m])* #[derive(Debug, Clone, Serialize, Deserialize)] #[serde(default)]
        pub struct $n { $( $(#[$fm])* pub $f: $t ),* }
        impl Default for $n { fn default() -> Self { Self { $( $f: $d ),* } } }
    };
}
fn env_nonempty(k: &str) -> Option<String> { std::env::var(k).ok().filter(|v| !v.is_empty()) }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct S3Config { pub bucket: String, pub prefix: String, pub region: String, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub secret_access_key: Option<String>, pub enable_virtual_host_style: bool }
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct GcsConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, pub credential: Option<String>, pub credential_path: Option<String>, pub service_account: Option<String>, pub scope: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AzblobConfig { pub container: String, pub prefix: String, pub endpoint: Option<String>, pub account_name: Option<String>, pub account_key: Option<String>, pub sas_token: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct OssConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub access_key_secret: Option<String>, pub security_token: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct R2Config { pub bucket: String, pub prefix: String, pub account_id: Option<String>, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub secret_access_key: Option<String> }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreConfig { Memory, LocalFs { root: String }, S3(S3Config), Gcs(GcsConfig), Azblob(AzblobConfig), Oss(OssConfig), R2(R2Config) }
fn parse_uri_parts(rest: &str) -> (&str, &str, std::collections::HashMap<String, String>) {
    let (path, qstr) = rest.split_once('?').unwrap_or((rest, ""));
    let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
    let mut qp = std::collections::HashMap::new();
    for pair in qstr.split('&').filter(|s| !s.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') && !v.is_empty() {
            qp.insert(k.to_ascii_lowercase(), v.to_string());
        }
    }
    (bucket, prefix.trim_matches('/'), qp)
}
impl ObjectStoreConfig { pub fn from_uri(uri: &str) -> Result<Self, String> {
        if uri == "memory://" || uri == "memory" { return Ok(Self::Memory); }
        if let Some(root) = uri.strip_prefix("file://") { return Ok(Self::LocalFs { root: root.into() }); }
        if let Some(rest) = uri.strip_prefix("s3://") {
            let (bucket, prefix, qp) = parse_uri_parts(rest);
            if bucket.is_empty() { return Err("s3:// URI must specify bucket".into()); }
            return Ok(Self::S3(S3Config {
                bucket: bucket.into(), prefix: prefix.into(),
                region: qp.get("region").cloned().or_else(|| env_nonempty("AWS_REGION")).unwrap_or_else(|| "us-east-1".into()),
                endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("AWS_ENDPOINT_URL")),
                access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("AWS_ACCESS_KEY_ID")),
                secret_access_key: qp.get("secret_access_key").cloned().or_else(|| env_nonempty("AWS_SECRET_ACCESS_KEY")),
                enable_virtual_host_style: qp.get("virtual_host_style").map(|v| v == "1" || v.eq_ignore_ascii_case("true")).unwrap_or_else(|| std::env::var("S3_VIRTUAL_HOST_STYLE").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))),
            })); }
        if let Some(rest) = uri.strip_prefix("gs://").or_else(|| uri.strip_prefix("gcs://")) {
            let (bucket, prefix, qp) = parse_uri_parts(rest);
            if bucket.is_empty() { return Err("gs:// URI must specify bucket".into()); }
            return Ok(Self::Gcs(GcsConfig {
                bucket: bucket.into(), prefix: prefix.into(),
                endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("GCS_ENDPOINT")).or_else(|| env_nonempty("STORAGE_EMULATOR_HOST")),
                credential: qp.get("credential").cloned().or_else(|| env_nonempty("GCS_CREDENTIAL")),
                credential_path: qp.get("credential_path").cloned().or_else(|| env_nonempty("GCS_CREDENTIAL_PATH")).or_else(|| env_nonempty("GOOGLE_APPLICATION_CREDENTIALS")),
                service_account: qp.get("service_account").cloned().or_else(|| env_nonempty("GCS_SERVICE_ACCOUNT")),
                scope: qp.get("scope").cloned().or_else(|| env_nonempty("GCS_SCOPE")),
            })); }
        if let Some(rest) = uri.strip_prefix("azblob://") {
            let (container, prefix, qp) = parse_uri_parts(rest);
            if container.is_empty() { return Err("azblob:// URI must specify container".into()); }
            return Ok(Self::Azblob(AzblobConfig {
                container: container.into(), prefix: prefix.into(),
                endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ENDPOINT")),
                account_name: qp.get("account_name").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT_NAME")).or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT")),
                account_key: qp.get("account_key").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT_KEY")).or_else(|| env_nonempty("AZURE_STORAGE_KEY")),
                sas_token: qp.get("sas_token").cloned().or_else(|| env_nonempty("AZURE_STORAGE_SAS_TOKEN")),
            })); }
        if let Some(rest) = uri.strip_prefix("oss://") {
            let (bucket, prefix, qp) = parse_uri_parts(rest);
            if bucket.is_empty() { return Err("oss:// URI must specify bucket".into()); }
            return Ok(Self::Oss(OssConfig {
                bucket: bucket.into(), prefix: prefix.into(),
                endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("OSS_ENDPOINT")),
                access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("OSS_ACCESS_KEY_ID")),
                access_key_secret: qp.get("access_key_secret").cloned().or_else(|| env_nonempty("OSS_ACCESS_KEY_SECRET")),
                security_token: qp.get("security_token").cloned().or_else(|| env_nonempty("OSS_SECURITY_TOKEN")),
            })); }
        if let Some(rest) = uri.strip_prefix("r2://") {
            let (bucket, prefix, qp) = parse_uri_parts(rest);
            if bucket.is_empty() { return Err("r2:// URI must specify bucket".into()); }
            let account_id = qp.get("account_id").cloned().or_else(|| env_nonempty("CLOUDFLARE_ACCOUNT_ID")).or_else(|| env_nonempty("R2_ACCOUNT_ID"));
            let endpoint = qp.get("endpoint").cloned().or_else(|| env_nonempty("R2_ENDPOINT")).or_else(|| env_nonempty("AWS_ENDPOINT_URL"))
                .or_else(|| account_id.as_ref().map(|aid| format!("https://{aid}.r2.cloudflarestorage.com")));
            return Ok(Self::R2(R2Config {
                bucket: bucket.into(), prefix: prefix.into(), account_id, endpoint,
                access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("R2_ACCESS_KEY_ID")).or_else(|| env_nonempty("AWS_ACCESS_KEY_ID")),
                secret_access_key: qp.get("secret_access_key").cloned().or_else(|| env_nonempty("R2_SECRET_ACCESS_KEY")).or_else(|| env_nonempty("AWS_SECRET_ACCESS_KEY")),
            })); }
        Err(format!("unsupported storage URI '{uri}' (expected memory://, file:///..., s3://, gs://, azblob://, oss://, or r2://)")) } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum EtcdCoordMode { #[default] Full, LeaseOnly }
def_cfg! { pub struct EtcdConfig {
        pub endpoints: Vec<String> = vec!["http://127.0.0.1:2379".into()], pub prefix: String = "/simpledb".into(), pub cell_id: String = "default".into(),
        pub mode: EtcdCoordMode = EtcdCoordMode::Full, pub username: Option<String> = None, pub password: Option<String> = None, pub tls: Option<ClientTlsConfig> = None,
        pub connect_timeout_ms: u64 = 3_000, pub request_timeout_ms: u64 = 2_000, pub keep_alive_interval_ms: u64 = 1_000, }}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(tag = "backend", rename_all = "snake_case")] #[allow(clippy::large_enum_variant)]
pub enum CoordinatorConfig { #[default] ObjectStore, Etcd(EtcdConfig) } def_cfg! { pub struct StorageConfig {
        pub object_store: ObjectStoreConfig = ObjectStoreConfig::Memory, pub group_commit_interval_ms: u64 = 5, pub group_commit_max_bytes: usize = 2 << 20,
        pub group_commit_tenant_max_bytes: usize = 1 << 20, pub memtable_size_bytes: usize = 16 << 20, pub max_imm_memtables: usize = 4,
        pub l0_compaction_trigger: usize = 4, pub l0_slowdown_trigger: usize = 12, pub l0_stop_trigger: usize = 20, pub sst_block_size_bytes: usize = 64 << 10,
        pub sst_small_whole_read_bytes: usize = 256 << 10, pub bloom_bits_per_key: usize = 10, pub block_cache_bytes: u64 = 256 << 20,
        pub local_disk_cache_dir: Option<String> = None, pub wal_ring_buffer_bytes: usize = 64 << 20, pub gc_grace_period_secs: u64 = 300,
        pub replica_poll_interval_ms: u64 = 50, pub replica_lsn_wait_timeout_ms: u64 = 250, pub blob_inline_threshold_bytes: usize = 4096,
        pub compaction_io_limit_bytes_per_sec: u64 = 0,
        #[serde(default)] pub coordinator: CoordinatorConfig = CoordinatorConfig::ObjectStore, }}
def_cfg! { pub struct TxnConfig { pub lock_wait_timeout_ms: u64 = 5_000, pub interactive_tx_idle_ttl_secs: u64 = 30, pub idempotency_ttl_secs: u64 = 600, pub write_buffer_spill_threshold_bytes: usize = 16 << 20, pub spill_dir: Option<String> = None }}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)] pub struct AuthConfig { pub auth_enabled: bool, pub admin_token: Option<String> }
def_cfg! { pub struct DiagnosticsConfig { pub slow_query_threshold_ms: u64 = 100, pub max_slow_queries: usize = 256, pub max_audit_events: usize = 512 }}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)] pub struct TlsConfig { pub cert_path: String, pub key_path: String, pub client_ca_path: Option<String> }
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)] pub struct ClientTlsConfig { pub ca_cert_path: Option<String>, pub client_cert_path: Option<String>, pub client_key_path: Option<String> }
pub type ClientTlsPemParts = (Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>)>);
impl ClientTlsConfig { pub fn load_pem_parts(&self) -> DbResult<ClientTlsPemParts> {
        let rd = |l, p: &str| std::fs::read(p).map_err(|e| DbError::Internal(format!("read {l} '{p}': {e}")));
        Ok((self.ca_cert_path.as_deref().map(|p| rd("CA", p)).transpose()?, match (&self.client_cert_path, &self.client_key_path) { (Some(c), Some(k)) => Some((rd("client cert", c)?, rd("client key", k)?)), _ => None }))
        } }
def_cfg! { pub struct HaConfig { pub enabled: bool = false, pub node_id: String = crate::short_id("node-", 8), pub advertise_url: Option<String> = None, pub lease_ttl_ms: u64 = 3_000, pub auto_promote: bool = false, pub router_url: Option<String> = None, pub router_admin_token: Option<String> = None }}
def_cfg! { pub struct AuditSinkConfig { pub object_store: Option<ObjectStoreConfig> = None, pub object_store_prefix: String = "audit".into(), pub webhook_url: Option<String> = None, pub webhook_secret: Option<String> = None, pub otlp_logs_endpoint: Option<String> = None, pub flush_interval_ms: u64 = 2_000, pub batch_size: usize = 256 }}
impl AuditSinkConfig { pub fn is_enabled(&self) -> bool { self.object_store.is_some() || self.webhook_url.is_some() || self.otlp_logs_endpoint.is_some() } }
def_cfg! { pub struct OtelConfig { pub otlp_traces_endpoint: Option<String> = None, pub service_name: String = "simpledb".into(), pub flush_interval_ms: u64 = 1_000 }}
def_cfg! { pub struct OidcConfig {
        pub enabled: bool = false, pub issuer: String = String::new(), pub audience: Option<String> = None, pub client_id: Option<String> = None,
        pub authorization_endpoint: Option<String> = None, pub token_endpoint: Option<String> = None, pub jwks_uri: Option<String> = None,
        pub hs256_secret: Option<String> = None, pub static_jwks: Option<serde_json::Value> = None,
        pub tenant_claim: String = "tenant".into(), pub roles_claim: String = "roles".into(), pub grants_claim: String = "grants".into(),
        pub admin_role: Option<String> = Some("simpledb_admin".into()), pub default_role: String = "reader".into(),
        pub jwks_cache_ttl_secs: u64 = 300, pub clock_skew_secs: u64 = 60, pub scopes: String = "openid profile email".into(),
    } }
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(default)] pub struct NodeFileConfig {
    pub cell_id: Option<String>, pub storage: Option<StorageConfig>, pub txn: Option<TxnConfig>, pub auth: Option<AuthConfig>, pub oidc: Option<OidcConfig>, pub diagnostics: Option<DiagnosticsConfig>,
    pub ha: Option<HaConfig>, pub audit_sink: Option<AuditSinkConfig>, pub otel: Option<OtelConfig>, pub tls: Option<TlsConfig>, pub client_tls: Option<ClientTlsConfig>,
    }
impl NodeFileConfig { pub fn load_from_json_file(path: &str) -> DbResult<Self> {
        serde_json::from_str(&std::fs::read_to_string(path).map_err(|e| DbError::Internal(format!("read config file '{path}': {e}")))?).map_err(|e| DbError::SemanticError(format!("invalid JSON config '{path}': {e}")))
        } }
