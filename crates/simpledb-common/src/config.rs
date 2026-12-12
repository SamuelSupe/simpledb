use serde::{Deserialize, Serialize}; use crate::{DbError, DbResult};
macro_rules! def_cfg {
    ($(#[$m:meta])* pub struct $n:ident { $( $(#[$fm:meta])* pub $f:ident : $t:ty = $d:expr ),* $(,)? }) => {
        $(#[$m])* #[derive(Debug, Clone, Serialize, Deserialize)] #[serde(default)]
        pub struct $n { $( $(#[$fm])* pub $f: $t ),* }
        impl Default for $n { fn default() -> Self { Self { $( $f: $d ),* } } }
    };
}
fn env_nonempty(k: &str) -> Option<String> { std::env::var(k).ok().filter(|v| !v.is_empty()) }
fn opt_redacted(v: &Option<String>) -> &'static str { if v.is_some() { "[REDACTED]" } else { "None" } }
/// Redact query parameters (which may contain cloud secrets/tokens) before logging a storage URI.
pub fn redact_storage_uri(uri: &str) -> String {
    match uri.split_once('?') { Some((base, _)) => format!("{base}?[REDACTED]"), None => uri.to_string() }
}
#[derive(Clone, Serialize, Deserialize)]
pub struct S3Config { pub bucket: String, pub prefix: String, pub region: String, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub secret_access_key: Option<String>, pub enable_virtual_host_style: bool }
impl std::fmt::Debug for S3Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3Config").field("bucket", &self.bucket).field("prefix", &self.prefix).field("region", &self.region).field("endpoint", &self.endpoint).field("access_key_id", &opt_redacted(&self.access_key_id)).field("secret_access_key", &opt_redacted(&self.secret_access_key)).field("enable_virtual_host_style", &self.enable_virtual_host_style).finish()
    }
}
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct GcsConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, pub credential: Option<String>, pub credential_path: Option<String>, pub service_account: Option<String>, pub scope: Option<String> }
impl std::fmt::Debug for GcsConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcsConfig").field("bucket", &self.bucket).field("prefix", &self.prefix).field("endpoint", &self.endpoint).field("credential", &opt_redacted(&self.credential)).field("credential_path", &self.credential_path).field("service_account", &self.service_account).field("scope", &self.scope).finish()
    }
}
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct AzblobConfig { pub container: String, pub prefix: String, pub endpoint: Option<String>, pub account_name: Option<String>, pub account_key: Option<String>, pub sas_token: Option<String> }
impl std::fmt::Debug for AzblobConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AzblobConfig").field("container", &self.container).field("prefix", &self.prefix).field("endpoint", &self.endpoint).field("account_name", &self.account_name).field("account_key", &opt_redacted(&self.account_key)).field("sas_token", &opt_redacted(&self.sas_token)).finish()
    }
}
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct OssConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub access_key_secret: Option<String>, pub security_token: Option<String> }
impl std::fmt::Debug for OssConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OssConfig").field("bucket", &self.bucket).field("prefix", &self.prefix).field("endpoint", &self.endpoint).field("access_key_id", &opt_redacted(&self.access_key_id)).field("access_key_secret", &opt_redacted(&self.access_key_secret)).field("security_token", &opt_redacted(&self.security_token)).finish()
    }
}
#[derive(Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct R2Config { pub bucket: String, pub prefix: String, pub account_id: Option<String>, pub endpoint: Option<String>, pub access_key_id: Option<String>, pub secret_access_key: Option<String> }
impl std::fmt::Debug for R2Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("R2Config").field("bucket", &self.bucket).field("prefix", &self.prefix).field("account_id", &self.account_id).field("endpoint", &self.endpoint).field("access_key_id", &opt_redacted(&self.access_key_id)).field("secret_access_key", &opt_redacted(&self.secret_access_key)).finish()
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreConfig { Memory, LocalFs { root: String }, S3(S3Config), Gcs(GcsConfig), Azblob(AzblobConfig), Oss(OssConfig), R2(R2Config) }
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len()
            && let (Some(hi), Some(lo)) = ((b[i + 1] as char).to_digit(16), (b[i + 2] as char).to_digit(16))
        {
            out.push(((hi << 4) | lo) as u8);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}
fn parse_uri_parts(rest: &str) -> (String, String, std::collections::HashMap<String, String>) {
    let no_frag = rest.split_once('#').map_or(rest, |(before, _)| before);
    let (path, qstr) = no_frag.split_once('?').unwrap_or((no_frag, ""));
    let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
    let mut qp = std::collections::HashMap::new();
    for pair in qstr.split('&').filter(|s| !s.is_empty()) {
        if let Some((k, v)) = pair.split_once('=') {
            let dec = percent_decode(v);
            if !dec.is_empty() { qp.insert(k.to_ascii_lowercase(), dec); }
        }
    }
    (percent_decode(bucket.trim()), percent_decode(prefix.trim_matches('/')), qp)
}
impl ObjectStoreConfig { pub fn from_uri(uri: &str) -> Result<Self, String> {
        let u = uri.trim();
        let lower_prefix = u.split_once("://").map(|(s, _)| s.to_ascii_lowercase());
        if u.eq_ignore_ascii_case("memory://") || u.eq_ignore_ascii_case("memory") { return Ok(Self::Memory); }
        let rest_after = u.split_once("://").map(|(_, r)| r).unwrap_or("");
        match lower_prefix.as_deref() {
            Some("file") => {
                let no_frag = rest_after.split_once('#').map_or(rest_after, |(b, _)| b);
                let path = percent_decode(no_frag.split_once('?').map_or(no_frag, |(b, _)| b).trim());
                if path.is_empty() { return Err("file:// URI must specify root path".into()); }
                Ok(Self::LocalFs { root: path })
            }
            Some("s3") => {
                let (bucket, prefix, qp) = parse_uri_parts(rest_after);
                if bucket.is_empty() { return Err("s3:// URI must specify bucket".into()); }
                Ok(Self::S3(S3Config {
                    bucket, prefix,
                    region: qp.get("region").cloned().or_else(|| env_nonempty("AWS_REGION")).or_else(|| env_nonempty("AWS_DEFAULT_REGION")).unwrap_or_else(|| "us-east-1".into()),
                    endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("AWS_ENDPOINT_URL")),
                    access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("AWS_ACCESS_KEY_ID")),
                    secret_access_key: qp.get("secret_access_key").cloned().or_else(|| env_nonempty("AWS_SECRET_ACCESS_KEY")),
                    enable_virtual_host_style: qp.get("virtual_host_style").map(|v| v == "1" || v.eq_ignore_ascii_case("true")).unwrap_or_else(|| std::env::var("S3_VIRTUAL_HOST_STYLE").is_ok_and(|v| v == "1" || v.eq_ignore_ascii_case("true"))),
                }))
            }
            Some("gs" | "gcs") => {
                let (bucket, prefix, qp) = parse_uri_parts(rest_after);
                if bucket.is_empty() { return Err("gs:// URI must specify bucket".into()); }
                let endpoint = qp.get("endpoint").cloned()
                    .or_else(|| env_nonempty("GCS_ENDPOINT"))
                    .or_else(|| env_nonempty("STORAGE_EMULATOR_HOST").map(|h| if h.contains("://") { h } else { format!("http://{h}") }));
                Ok(Self::Gcs(GcsConfig {
                    bucket, prefix, endpoint,
                    credential: qp.get("credential").cloned().or_else(|| env_nonempty("GCS_CREDENTIAL")),
                    credential_path: qp.get("credential_path").cloned().or_else(|| env_nonempty("GCS_CREDENTIAL_PATH")).or_else(|| env_nonempty("GOOGLE_APPLICATION_CREDENTIALS")),
                    service_account: qp.get("service_account").cloned().or_else(|| env_nonempty("GCS_SERVICE_ACCOUNT")),
                    scope: qp.get("scope").cloned().or_else(|| env_nonempty("GCS_SCOPE")),
                }))
            }
            Some("azblob") => {
                let (container, prefix, qp) = parse_uri_parts(rest_after);
                if container.is_empty() { return Err("azblob:// URI must specify container".into()); }
                let account_name = qp.get("account_name").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT_NAME")).or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT"));
                let endpoint = qp.get("endpoint").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ENDPOINT"))
                    .or_else(|| account_name.as_ref().map(|an| format!("https://{an}.blob.core.windows.net")));
                Ok(Self::Azblob(AzblobConfig {
                    container, prefix, endpoint, account_name,
                    account_key: qp.get("account_key").cloned().or_else(|| env_nonempty("AZURE_STORAGE_ACCOUNT_KEY")).or_else(|| env_nonempty("AZURE_STORAGE_KEY")),
                    sas_token: qp.get("sas_token").cloned().or_else(|| env_nonempty("AZURE_STORAGE_SAS_TOKEN")),
                }))
            }
            Some("oss") => {
                let (bucket, prefix, qp) = parse_uri_parts(rest_after);
                if bucket.is_empty() { return Err("oss:// URI must specify bucket".into()); }
                Ok(Self::Oss(OssConfig {
                    bucket, prefix,
                    endpoint: qp.get("endpoint").cloned().or_else(|| env_nonempty("OSS_ENDPOINT")),
                    access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("OSS_ACCESS_KEY_ID")),
                    access_key_secret: qp.get("access_key_secret").cloned().or_else(|| env_nonempty("OSS_ACCESS_KEY_SECRET")),
                    security_token: qp.get("security_token").cloned().or_else(|| env_nonempty("OSS_SECURITY_TOKEN")),
                }))
            }
            Some("r2") => {
                let (bucket, prefix, qp) = parse_uri_parts(rest_after);
                if bucket.is_empty() { return Err("r2:// URI must specify bucket".into()); }
                let uri_aid = qp.get("account_id").cloned();
                let account_id = uri_aid.clone().or_else(|| env_nonempty("CLOUDFLARE_ACCOUNT_ID")).or_else(|| env_nonempty("R2_ACCOUNT_ID"));
                let endpoint = qp.get("endpoint").cloned()
                    .or_else(|| uri_aid.as_ref().map(|aid| format!("https://{aid}.r2.cloudflarestorage.com")))
                    .or_else(|| env_nonempty("R2_ENDPOINT"))
                    .or_else(|| env_nonempty("AWS_ENDPOINT_URL"))
                    .or_else(|| account_id.as_ref().map(|aid| format!("https://{aid}.r2.cloudflarestorage.com")));
                Ok(Self::R2(R2Config {
                    bucket, prefix, account_id, endpoint,
                    access_key_id: qp.get("access_key_id").cloned().or_else(|| env_nonempty("R2_ACCESS_KEY_ID")).or_else(|| env_nonempty("AWS_ACCESS_KEY_ID")),
                    secret_access_key: qp.get("secret_access_key").cloned().or_else(|| env_nonempty("R2_SECRET_ACCESS_KEY")).or_else(|| env_nonempty("AWS_SECRET_ACCESS_KEY")),
                }))
            }
            _ => Err(format!("unsupported storage URI '{uri}' (expected memory://, file:///..., s3://, gs://, azblob://, oss://, or r2://)")),
        }
    } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum EtcdCoordMode { #[default] Full, LeaseOnly }
def_cfg! { pub struct EtcdConfig {
        pub endpoints: Vec<String> = vec!["http://127.0.0.1:2379".into()], pub prefix: String = "/simpledb".into(), pub cell_id: String = "default".into(),
        pub mode: EtcdCoordMode = EtcdCoordMode::Full, pub username: Option<String> = None, pub password: Option<String> = None, pub tls: Option<ClientTlsConfig> = None,
        pub connect_timeout_ms: u64 = 3_000, pub request_timeout_ms: u64 = 2_000, pub keep_alive_interval_ms: u64 = 1_000, }}
#[derive(Debug, Clone, Default, Serialize, Deserialize)] #[serde(tag = "backend", rename_all = "snake_case")] #[allow(clippy::large_enum_variant)]
pub enum CoordinatorConfig { #[default] ObjectStore, Etcd(EtcdConfig) }
/// A fixed set of three dedicated append logs, with a private client identity.
/// Keep the endpoints in stable order across every primary and replica.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalVoters {
    pub endpoints: [String; 3],
    pub tls: ClientTlsConfig,
}
def_cfg! { pub struct StorageConfig {
        pub object_store: ObjectStoreConfig = ObjectStoreConfig::Memory, pub local_append_wal: bool = false, pub group_commit_interval_ms: u64 = 5, pub group_commit_max_bytes: usize = 2 << 20,
        pub group_commit_tenant_max_bytes: usize = 1 << 20, pub memtable_size_bytes: usize = 16 << 20, pub max_imm_memtables: usize = 4,
        pub wal_upload_concurrency: usize = 1, pub replicated_wal: bool = false,
        pub wal_voters: Option<WalVoters> = None, pub adaptive_group_commit: bool = true, pub readable_snapshots: bool = true,
        pub wal_max_pending_transactions: usize = 1024, pub wal_max_pending_bytes: usize = 64 << 20,
        pub wal_max_pending_tenant_bytes: usize = 32 << 20, pub wal_max_pending_age_ms: u64 = 1_000,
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
        let client_id = match (&self.client_cert_path, &self.client_key_path) {
            (Some(c), Some(k)) => Some((rd("client cert", c)?, rd("client key", k)?)),
            (None, None) => None,
            _ => return Err(DbError::SemanticError("both client_cert_path and client_key_path must be specified together".into())),
        };
        Ok((self.ca_cert_path.as_deref().map(|p| rd("CA", p)).transpose()?, client_id))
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
