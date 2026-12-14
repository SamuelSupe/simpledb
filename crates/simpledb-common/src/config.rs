use crate::{DbError, DbResult};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
fn env_ne(k: &str) -> Option<String> {
    std::env::var(k).ok().filter(|v| !v.is_empty())
}
fn opt_redacted(v: &Option<String>) -> &'static str {
    if v.is_some() { "[REDACTED]" } else { "None" }
}
fn uri_p(qp: &HashMap<String, String>, k: &str, envs: &[&str]) -> Option<String> {
    qp.get(k)
        .cloned()
        .or_else(|| envs.iter().find_map(|e| env_ne(e)))
}
macro_rules! def_cfg {
    ($(#[$m:meta])* pub struct $n:ident { $( $(#[$fm:meta])* $(@secret $s:ident)? pub $f:ident : $t:ty = $d:expr ),* $(,)? }) => {
        $(#[$m])* #[derive(Clone, Serialize, Deserialize)] #[serde(default)]
        pub struct $n { $( $(#[$fm])* pub $f: $t ),* } impl Default for $n { fn default() -> Self { Self { $( $f: $d ),* } } }
        impl std::fmt::Debug for $n { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let mut ds = f.debug_struct(stringify!($n)); $( def_cfg!(@dbg ds, self, $f $(, $s)?); )* ds.finish()
        } } };
    (@dbg $ds:ident, $self:ident, $f:ident, secret) => { $ds.field(stringify!($f), &opt_redacted(&$self.$f)); };
    (@dbg $ds:ident, $self:ident, $f:ident) => { $ds.field(stringify!($f), &$self.$f); }; }
pub fn redact_storage_uri(uri: &str) -> String {
    let (no_frag, had_frag) = match uri.split_once('#') {
        Some((b, _)) => (b, true),
        None => (uri, false),
    };
    let (base, had_q) = match no_frag.split_once('?') {
        Some((b, _)) => (b, true),
        None => (no_frag, false),
    };
    let mut out = if let Some((sc, rest)) = base.split_once("://")
        && let Some(at) = rest[..rest.find('/').unwrap_or(rest.len())].rfind('@')
    {
        format!("{sc}://[REDACTED]@{}", &rest[at + 1..])
    } else {
        base.to_string()
    };
    if had_q {
        out.push_str("?[REDACTED]");
    }
    if had_frag {
        out.push_str("#[REDACTED]");
    }
    out
}
def_cfg! { pub struct S3Config { pub bucket: String = String::new(), pub prefix: String = String::new(), pub region: String = String::new(), pub endpoint: Option<String> = None, @secret secret pub access_key_id: Option<String> = None, @secret secret pub secret_access_key: Option<String> = None, pub enable_virtual_host_style: bool = false } }
def_cfg! { pub struct GcsConfig { pub bucket: String = String::new(), pub prefix: String = String::new(), pub endpoint: Option<String> = None, @secret secret pub credential: Option<String> = None, pub credential_path: Option<String> = None, pub service_account: Option<String> = None, pub scope: Option<String> = None } }
def_cfg! { pub struct AzblobConfig { pub container: String = String::new(), pub prefix: String = String::new(), pub endpoint: Option<String> = None, pub account_name: Option<String> = None, @secret secret pub account_key: Option<String> = None, @secret secret pub sas_token: Option<String> = None } }
def_cfg! { pub struct OssConfig { pub bucket: String = String::new(), pub prefix: String = String::new(), pub endpoint: Option<String> = None, @secret secret pub access_key_id: Option<String> = None, @secret secret pub access_key_secret: Option<String> = None, @secret secret pub security_token: Option<String> = None } }
def_cfg! { pub struct R2Config { pub bucket: String = String::new(), pub prefix: String = String::new(), pub account_id: Option<String> = None, pub endpoint: Option<String> = None, @secret secret pub access_key_id: Option<String> = None, @secret secret pub secret_access_key: Option<String> = None } }
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ObjectStoreConfig {
    Memory,
    LocalFs { root: String },
    S3(S3Config),
    Gcs(GcsConfig),
    Azblob(AzblobConfig),
    Oss(OssConfig),
    R2(R2Config),
}
fn percent_decode(s: &str) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0);
    while i < b.len() {
        if b[i] == b'%'
            && i + 2 < b.len()
            && let (Some(h), Some(l)) = (
                (b[i + 1] as char).to_digit(16),
                (b[i + 2] as char).to_digit(16),
            )
        {
            out.push(((h << 4) | l) as u8);
            i += 3;
            continue;
        }
        out.push(b[i]);
        i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}
fn parse_uri_parts(rest: &str) -> (String, String, HashMap<String, String>) {
    let no_frag = rest.split_once('#').map_or(rest, |(b, _)| b);
    let (path, qstr) = no_frag.split_once('?').unwrap_or((no_frag, ""));
    let (bucket, prefix) = path.split_once('/').unwrap_or((path, ""));
    let qp = qstr
        .split('&')
        .filter_map(|p| p.split_once('='))
        .filter_map(|(k, v)| {
            let d = percent_decode(v);
            (!d.is_empty()).then(|| (k.to_ascii_lowercase(), d))
        })
        .collect();
    (
        percent_decode(bucket.trim()),
        percent_decode(prefix.trim_matches('/')),
        qp,
    )
}
impl ObjectStoreConfig {
    pub fn from_uri(uri: &str) -> Result<Self, String> {
        let u = uri.trim();
        if u.eq_ignore_ascii_case("memory://") || u.eq_ignore_ascii_case("memory") {
            return Ok(Self::Memory);
        }
        let (sc, rest) = u
            .split_once("://")
            .map(|(s, r)| (s.to_ascii_lowercase(), r))
            .unwrap_or_default();
        if sc == "file" {
            let nf = rest.split_once('#').map_or(rest, |(b, _)| b);
            let p = percent_decode(nf.split_once('?').map_or(nf, |(b, _)| b).trim());
            return if p.is_empty() {
                Err("file:// URI must specify root path".into())
            } else {
                Ok(Self::LocalFs { root: p })
            };
        }
        let (bucket, prefix, qp) = parse_uri_parts(rest);
        let p = |k: &str, envs: &[&str]| uri_p(&qp, k, envs);
        let req = |lbl: &str| {
            (!bucket.is_empty())
                .then_some(())
                .ok_or_else(|| format!("{sc}:// URI must specify {lbl}"))
        };
        match sc.as_str() {
            "s3" => {
                req("bucket")?;
                Ok(Self::S3(S3Config {
                    bucket,
                    prefix,
                    region: p("region", &["AWS_REGION", "AWS_DEFAULT_REGION"])
                        .unwrap_or_else(|| "us-east-1".into()),
                    endpoint: p("endpoint", &["AWS_ENDPOINT_URL"]),
                    access_key_id: p("access_key_id", &["AWS_ACCESS_KEY_ID"]),
                    secret_access_key: p("secret_access_key", &["AWS_SECRET_ACCESS_KEY"]),
                    enable_virtual_host_style: p("virtual_host_style", &["S3_VIRTUAL_HOST_STYLE"])
                        .is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true")),
                }))
            }
            "gs" | "gcs" => {
                req("bucket")?;
                Ok(Self::Gcs(GcsConfig {
                    bucket,
                    prefix,
                    endpoint: p("endpoint", &["GCS_ENDPOINT"]).or_else(|| {
                        env_ne("STORAGE_EMULATOR_HOST").map(|h| {
                            if h.contains("://") {
                                h
                            } else {
                                format!("http://{h}")
                            }
                        })
                    }),
                    credential: p("credential", &["GCS_CREDENTIAL"]),
                    credential_path: p(
                        "credential_path",
                        &["GCS_CREDENTIAL_PATH", "GOOGLE_APPLICATION_CREDENTIALS"],
                    ),
                    service_account: p("service_account", &["GCS_SERVICE_ACCOUNT"]),
                    scope: p("scope", &["GCS_SCOPE"]),
                }))
            }
            "azblob" => {
                req("container")?;
                let an = p(
                    "account_name",
                    &["AZURE_STORAGE_ACCOUNT_NAME", "AZURE_STORAGE_ACCOUNT"],
                );
                Ok(Self::Azblob(AzblobConfig {
                    container: bucket,
                    prefix,
                    endpoint: p("endpoint", &["AZURE_STORAGE_ENDPOINT"]).or_else(|| {
                        an.as_ref()
                            .map(|a| format!("https://{a}.blob.core.windows.net"))
                    }),
                    account_name: an,
                    account_key: p(
                        "account_key",
                        &["AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_KEY"],
                    ),
                    sas_token: p("sas_token", &["AZURE_STORAGE_SAS_TOKEN"]),
                }))
            }
            "oss" => {
                req("bucket")?;
                Ok(Self::Oss(OssConfig {
                    bucket,
                    prefix,
                    endpoint: p("endpoint", &["OSS_ENDPOINT"]),
                    access_key_id: p("access_key_id", &["OSS_ACCESS_KEY_ID"]),
                    access_key_secret: p("access_key_secret", &["OSS_ACCESS_KEY_SECRET"]),
                    security_token: p("security_token", &["OSS_SECURITY_TOKEN"]),
                }))
            }
            "r2" => {
                req("bucket")?;
                let u_aid = qp.get("account_id").cloned();
                let aid = u_aid
                    .clone()
                    .or_else(|| env_ne("CLOUDFLARE_ACCOUNT_ID"))
                    .or_else(|| env_ne("R2_ACCOUNT_ID"));
                let r2_ep = |a: &String| format!("https://{a}.r2.cloudflarestorage.com");
                let ep = qp
                    .get("endpoint")
                    .cloned()
                    .or_else(|| u_aid.as_ref().map(r2_ep))
                    .or_else(|| env_ne("R2_ENDPOINT"))
                    .or_else(|| env_ne("AWS_ENDPOINT_URL"))
                    .or_else(|| aid.as_ref().map(r2_ep));
                Ok(Self::R2(R2Config {
                    bucket,
                    prefix,
                    account_id: aid,
                    endpoint: ep,
                    access_key_id: p("access_key_id", &["R2_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"]),
                    secret_access_key: p(
                        "secret_access_key",
                        &["R2_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"],
                    ),
                }))
            }
            // BUG-56a: redact credentials/query params in unsupported URI error messages.
            _ => Err(format!(
                "unsupported storage URI '{}' (expected memory://, file:///..., s3://, gs://, azblob://, oss://, or r2://)",
                redact_storage_uri(uri)
            )),
        }
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EtcdCoordMode {
    #[default]
    Full,
    LeaseOnly,
}
def_cfg! { pub struct EtcdConfig { pub endpoints: Vec<String> = vec!["http://127.0.0.1:2379".into()], pub prefix: String = "/simpledb".into(), pub cell_id: String = "default".into(), pub mode: EtcdCoordMode = EtcdCoordMode::Full, pub username: Option<String> = None, @secret secret pub password: Option<String> = None, pub tls: Option<ClientTlsConfig> = None, pub connect_timeout_ms: u64 = 3_000, pub request_timeout_ms: u64 = 2_000, pub keep_alive_interval_ms: u64 = 1_000 } }
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(tag = "backend", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum CoordinatorConfig {
    #[default]
    ObjectStore,
    Etcd(EtcdConfig),
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalVoters {
    pub endpoints: [String; 3],
    pub tls: ClientTlsConfig,
}
def_cfg! { pub struct StorageConfig { pub object_store: ObjectStoreConfig = ObjectStoreConfig::Memory, pub local_append_wal: bool = false, pub group_commit_interval_ms: u64 = 5, pub group_commit_max_bytes: usize = 2 << 20, pub group_commit_tenant_max_bytes: usize = 1 << 20, pub memtable_size_bytes: usize = 16 << 20, pub max_imm_memtables: usize = 4, pub wal_upload_concurrency: usize = 1, pub replicated_wal: bool = false, pub wal_voters: Option<WalVoters> = None, pub adaptive_group_commit: bool = true, pub readable_snapshots: bool = true, pub wal_max_pending_transactions: usize = 1024, pub wal_max_pending_bytes: usize = 64 << 20, pub wal_max_pending_tenant_bytes: usize = 32 << 20, pub wal_max_pending_age_ms: u64 = 1_000, pub l0_compaction_trigger: usize = 4, pub l0_slowdown_trigger: usize = 12, pub l0_stop_trigger: usize = 20, pub sst_block_size_bytes: usize = 64 << 10, pub sst_small_whole_read_bytes: usize = 256 << 10, pub bloom_bits_per_key: usize = 10, pub block_cache_bytes: u64 = 256 << 20, pub local_disk_cache_dir: Option<String> = None, pub wal_ring_buffer_bytes: usize = 64 << 20, pub gc_grace_period_secs: u64 = 300, pub replica_poll_interval_ms: u64 = 50, pub replica_lsn_wait_timeout_ms: u64 = 250, pub blob_inline_threshold_bytes: usize = 4096, pub compaction_io_limit_bytes_per_sec: u64 = 0, #[serde(default)] pub coordinator: CoordinatorConfig = CoordinatorConfig::ObjectStore } }
def_cfg! { pub struct TxnConfig { pub lock_wait_timeout_ms: u64 = 5_000, pub interactive_tx_idle_ttl_secs: u64 = 30, pub idempotency_ttl_secs: u64 = 600, pub write_buffer_spill_threshold_bytes: usize = 16 << 20, pub spill_dir: Option<String> = None } }
def_cfg! { pub struct AuthConfig { pub auth_enabled: bool = false, @secret secret pub admin_token: Option<String> = None } }
def_cfg! { pub struct DiagnosticsConfig { pub slow_query_threshold_ms: u64 = 100, pub max_slow_queries: usize = 256, pub max_audit_events: usize = 512 } }
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct TlsConfig {
    pub cert_path: String,
    pub key_path: String,
    pub client_ca_path: Option<String>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct ClientTlsConfig {
    pub ca_cert_path: Option<String>,
    pub client_cert_path: Option<String>,
    pub client_key_path: Option<String>,
}
pub type ClientTlsPemParts = (Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>)>);
impl ClientTlsConfig {
    pub fn load_pem_parts(&self) -> DbResult<ClientTlsPemParts> {
        let rd = |l, p: &str| {
            std::fs::read(p).map_err(|e| DbError::Internal(format!("read {l} '{p}': {e}")))
        };
        let id = match (&self.client_cert_path, &self.client_key_path) {
            (Some(c), Some(k)) => Some((rd("client cert", c)?, rd("client key", k)?)),
            (None, None) => None,
            _ => {
                return Err(DbError::SemanticError(
                    "both client_cert_path and client_key_path must be specified together".into(),
                ));
            }
        };
        Ok((
            self.ca_cert_path
                .as_deref()
                .map(|p| rd("CA", p))
                .transpose()?,
            id,
        ))
    }
}
def_cfg! { pub struct HaConfig { pub enabled: bool = false, pub node_id: String = crate::short_id("node-", 8), pub advertise_url: Option<String> = None, pub lease_ttl_ms: u64 = 3_000, pub auto_promote: bool = false, pub router_url: Option<String> = None, @secret secret pub router_admin_token: Option<String> = None } }
def_cfg! { pub struct AuditSinkConfig { pub object_store: Option<ObjectStoreConfig> = None, pub object_store_prefix: String = "audit".into(), pub webhook_url: Option<String> = None, @secret secret pub webhook_secret: Option<String> = None, pub otlp_logs_endpoint: Option<String> = None, pub flush_interval_ms: u64 = 2_000, pub batch_size: usize = 256 } }
impl AuditSinkConfig {
    pub fn is_enabled(&self) -> bool {
        self.object_store.is_some()
            || self.webhook_url.is_some()
            || self.otlp_logs_endpoint.is_some()
    }
}
def_cfg! { pub struct OtelConfig { pub otlp_traces_endpoint: Option<String> = None, pub service_name: String = "simpledb".into(), pub flush_interval_ms: u64 = 1_000 } }
def_cfg! { pub struct OidcConfig { pub enabled: bool = false, pub issuer: String = String::new(), pub audience: Option<String> = None, pub client_id: Option<String> = None, pub authorization_endpoint: Option<String> = None, pub token_endpoint: Option<String> = None, pub jwks_uri: Option<String> = None, @secret secret pub hs256_secret: Option<String> = None, pub static_jwks: Option<serde_json::Value> = None, pub tenant_claim: String = "tenant".into(), pub roles_claim: String = "roles".into(), pub grants_claim: String = "grants".into(), pub admin_role: Option<String> = Some("simpledb_admin".into()), pub default_role: String = "reader".into(), pub jwks_cache_ttl_secs: u64 = 300, pub clock_skew_secs: u64 = 60, pub scopes: String = "openid profile email".into() } }
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum TsoMode {
    #[default]
    Embedded,
    Remote {
        endpoints: Vec<String>,
    },
}
def_cfg! {
    pub struct DistributedConfig {
        pub enabled: bool = false,
        pub tso_mode: TsoMode = TsoMode::Embedded,
        pub tso_window_ms: u64 = 3_000,
        pub tso_batch_wait_us: u64 = 50,
        pub async_commit: bool = true,
        pub async_commit_max_keys: usize = 256,
        pub async_commit_max_secondary_bytes: usize = 4_096,
        pub lock_ttl_ms: u32 = 3_000,
        pub safe_ts_broadcast_interval_ms: u64 = 10,
        pub gc_safepoint_interval_secs: u64 = 10,
        pub default_hash_partitions: u32 = 16,
        pub broadcast_join_max_bytes: usize = 4 << 20,
        @secret secret pub internal_auth_token: Option<String> = None,
    }
}
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct NodeFileConfig {
    pub cell_id: Option<String>,
    pub storage: Option<StorageConfig>,
    pub txn: Option<TxnConfig>,
    pub auth: Option<AuthConfig>,
    pub oidc: Option<OidcConfig>,
    pub diagnostics: Option<DiagnosticsConfig>,
    pub ha: Option<HaConfig>,
    pub audit_sink: Option<AuditSinkConfig>,
    pub otel: Option<OtelConfig>,
    pub tls: Option<TlsConfig>,
    pub client_tls: Option<ClientTlsConfig>,
    pub distributed: Option<DistributedConfig>,
}
impl NodeFileConfig {
    pub fn load_from_json_file(path: &str) -> DbResult<Self> {
        serde_json::from_str(
            &std::fs::read_to_string(path)
                .map_err(|e| DbError::Internal(format!("read config file '{path}': {e}")))?,
        )
        .map_err(|e| DbError::SemanticError(format!("invalid JSON config '{path}': {e}")))
    }
}
