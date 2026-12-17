use crate::{DbError, DbResult};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
def_fns! {
    fn env_ne(k: &str) -> Option<String> { std::env::var(k).ok().filter(|v| !v.is_empty()) }
    fn opt_redacted(v: &Option<String>) -> &'static str { if v.is_some() { "[REDACTED]" } else { "None" } }
    fn uri_p(qp: &HashMap<String, String>, k: &str, envs: &[&str]) -> Option<String> { qp.get(k).cloned().or_else(|| envs.iter().find_map(|e| env_ne(e))) }
    fn split_pq(rest: &str) -> (&str, &str) { let nf = rest.split_once('#').map_or(rest, |(b, _)| b); nf.split_once('?').unwrap_or((nf, "")) }
}
macro_rules! def_cfg {
    ($(#[$m:meta])* pub struct $n:ident { $( $(#[$fm:meta])* $(@secret $s:ident)? pub $f:ident : $t:ty $(= $d:expr)? ),* $(,)? }) => {
        $(#[$m])* #[derive(Clone, Serialize, Deserialize)] #[serde(default)]
        pub struct $n { $( $(#[$fm])* pub $f: $t ),* }
        impl Default for $n { fn default() -> Self { Self { $( $f: def_cfg!(@def $($d)?) ),* } } }
        impl std::fmt::Debug for $n { fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let mut ds = f.debug_struct(stringify!($n)); $( def_cfg!(@dbg ds, self, $f $(, $s)?); )* ds.finish()
        } } };
    (@def $d:expr) => { $d }; (@def) => { Default::default() };
    (@dbg $ds:ident, $self:ident, $f:ident, secret) => { $ds.field(stringify!($f), &opt_redacted(&$self.$f)); };
    (@dbg $ds:ident, $self:ident, $f:ident) => { $ds.field(stringify!($f), &$self.$f); };
}
macro_rules! def_serde_enums {
    ($($(#[$m:meta])* @d($($d:ident),*) pub enum $n:ident { $($body:tt)* })*) => {
        $(#[derive(Debug, Clone, Serialize, Deserialize $(, $d)*)] $(#[$m])* pub enum $n { $($body)* })*
    };
}
macro_rules! uri_cfg {
    ($p:ident, $ty:ident { $($f:ident: $k:literal => [$($e:literal),*]),* $(; $($ef:ident: $ev:expr),*)? }) => {
        $ty { $($f: $p($k, &[$($e),*]),)* $($($ef: $ev,)*)? }
    };
}
pub fn redact_storage_uri(uri: &str) -> String {
    let (nf, hf) = uri.split_once('#').map_or((uri, ""), |(b, _)| (b, "#[REDACTED]"));
    let (base, hq) = nf.split_once('?').map_or((nf, ""), |(b, _)| (b, "?[REDACTED]")); let head = match base.split_once("://") {
        Some((sc, r)) => match r[..r.find('/').unwrap_or(r.len())].rfind('@') {
            Some(at) => format!("{sc}://[REDACTED]@{}", &r[at + 1..]), None => base.to_string(),
        }, None => base.to_string(),
    }; format!("{head}{hq}{hf}")
}
def_cfg! { pub struct S3Config { pub bucket: String, pub prefix: String, pub region: String, pub endpoint: Option<String>, @secret secret pub access_key_id: Option<String>, @secret secret pub secret_access_key: Option<String>, pub enable_virtual_host_style: bool } }
def_cfg! { pub struct GcsConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, @secret secret pub credential: Option<String>, pub credential_path: Option<String>, pub service_account: Option<String>, pub scope: Option<String> } }
def_cfg! { pub struct AzblobConfig { pub container: String, pub prefix: String, pub endpoint: Option<String>, pub account_name: Option<String>, @secret secret pub account_key: Option<String>, @secret secret pub sas_token: Option<String> } }
def_cfg! { pub struct OssConfig { pub bucket: String, pub prefix: String, pub endpoint: Option<String>, @secret secret pub access_key_id: Option<String>, @secret secret pub access_key_secret: Option<String>, @secret secret pub security_token: Option<String> } }
def_cfg! { pub struct R2Config { pub bucket: String, pub prefix: String, pub account_id: Option<String>, pub endpoint: Option<String>, @secret secret pub access_key_id: Option<String>, @secret secret pub secret_access_key: Option<String> } }
def_serde_enums! {
    @d() pub enum ObjectStoreConfig { Memory, LocalFs { root: String }, S3(S3Config), Gcs(GcsConfig), Azblob(AzblobConfig), Oss(OssConfig), R2(R2Config) }
    #[serde(rename_all = "snake_case")] @d(Copy, PartialEq, Eq, Default) pub enum EtcdCoordMode { #[default] Full, LeaseOnly }
    #[serde(tag = "backend", rename_all = "snake_case")] #[allow(clippy::large_enum_variant)] @d(Default) pub enum CoordinatorConfig { #[default] ObjectStore, Etcd(EtcdConfig) }
    #[serde(tag = "mode", rename_all = "snake_case")] @d(PartialEq, Eq, Default) pub enum TsoMode { #[default] Embedded, Remote { endpoints: Vec<String> } }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalVoters {
    pub endpoints: [String; 3],
    pub tls: ClientTlsConfig,
    /// When set, route requests through the single-port Multi-LS Shared Log Service (`MultiLsRequest`)
    /// under this `ls_id` instead of legacy per-port `Request` frames.
    #[serde(default)]
    pub ls_id: Option<String>,
}
fn percent_decode(s: &str) -> String {
    let (b, mut out, mut i) = (s.as_bytes(), Vec::with_capacity(s.len()), 0); while i < b.len() {
        if b[i] == b'%' && i + 2 < b.len() && let (Some(h), Some(l)) = ((b[i + 1] as char).to_digit(16), (b[i + 2] as char).to_digit(16))
        { out.push(((h << 4) | l) as u8); i += 3; continue; }
        out.push(b[i]); i += 1;
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}
fn parse_uri_parts(rest: &str) -> (String, String, HashMap<String, String>) {
    let (path, qstr) = split_pq(rest); let (bucket, prefix) = path.split_once('/').unwrap_or((path, "")); let qp = qstr.split('&')
        .filter_map(|p| p.split_once('=')).filter_map(|(k, v)| { let d = percent_decode(v); (!d.is_empty()).then(|| (k.to_ascii_lowercase(), d)) })
        .collect();
    (percent_decode(bucket.trim()), percent_decode(prefix.trim_matches('/')), qp)
}
impl ObjectStoreConfig {
    pub fn from_uri(uri: &str) -> Result<Self, String> {
        let u = uri.trim(); if u.eq_ignore_ascii_case("memory://") || u.eq_ignore_ascii_case("memory") { return Ok(Self::Memory); }
        let (sc, rest) = u.split_once("://").map(|(s, r)| (s.to_ascii_lowercase(), r)).unwrap_or_default(); if sc == "file" {
            let root = percent_decode(split_pq(rest).0.trim()); return (!root.is_empty())
                .then_some(Self::LocalFs { root }).ok_or_else(|| "file:// URI must specify root path".into());
        }
        let (bucket, prefix, qp) = parse_uri_parts(rest); let p = |k: &str, envs: &[&str]| uri_p(&qp, k, envs);
        let req = |lbl: &str| { (!bucket.is_empty()).then_some(()).ok_or_else(|| format!("{sc}:// URI must specify {lbl}")) }; match sc.as_str() {
            "s3" => {
                req("bucket")?; let reg = p("region", &["AWS_REGION", "AWS_DEFAULT_REGION"]);
                let vhs = p("virtual_host_style", &["S3_VIRTUAL_HOST_STYLE"]).is_some_and(|v| v == "1" || v.eq_ignore_ascii_case("true"));
                Ok(Self::S3(
                    uri_cfg! { p, S3Config { endpoint: "endpoint" => ["AWS_ENDPOINT_URL"], access_key_id: "access_key_id" => ["AWS_ACCESS_KEY_ID"], secret_access_key: "secret_access_key" => ["AWS_SECRET_ACCESS_KEY"]; bucket: bucket, prefix: prefix, region: reg.unwrap_or_else(|| "us-east-1".into()), enable_virtual_host_style: vhs } },
                ))
            }
            "gs" | "gcs" => {
                req("bucket")?; let ep = p("endpoint", &["GCS_ENDPOINT"]).or_else(|| {
                    env_ne("STORAGE_EMULATOR_HOST").map(|h| { if h.contains("://") { h } else { format!("http://{h}") } })
                }); Ok(Self::Gcs(
                    uri_cfg! { p, GcsConfig { credential: "credential" => ["GCS_CREDENTIAL"], credential_path: "credential_path" => ["GCS_CREDENTIAL_PATH", "GOOGLE_APPLICATION_CREDENTIALS"], service_account: "service_account" => ["GCS_SERVICE_ACCOUNT"], scope: "scope" => ["GCS_SCOPE"]; bucket: bucket, prefix: prefix, endpoint: ep } },
                ))
            }
            "azblob" => {
                req("container")?; let an = p("account_name", &["AZURE_STORAGE_ACCOUNT_NAME", "AZURE_STORAGE_ACCOUNT"]);
                let ep = p("endpoint", &["AZURE_STORAGE_ENDPOINT"]).or_else(|| { an.as_ref().map(|a| format!("https://{a}.blob.core.windows.net")) });
                Ok(Self::Azblob(
                    uri_cfg! { p, AzblobConfig { account_key: "account_key" => ["AZURE_STORAGE_ACCOUNT_KEY", "AZURE_STORAGE_KEY"], sas_token: "sas_token" => ["AZURE_STORAGE_SAS_TOKEN"]; container: bucket, prefix: prefix, endpoint: ep, account_name: an } },
                ))
            }
            "oss" => {
                req("bucket")?; Ok(Self::Oss(
                    uri_cfg! { p, OssConfig { endpoint: "endpoint" => ["OSS_ENDPOINT"], access_key_id: "access_key_id" => ["OSS_ACCESS_KEY_ID"], access_key_secret: "access_key_secret" => ["OSS_ACCESS_KEY_SECRET"], security_token: "security_token" => ["OSS_SECURITY_TOKEN"]; bucket: bucket, prefix: prefix } },
                ))
            }
            "r2" => {
                req("bucket")?; let aid = p("account_id", &["CLOUDFLARE_ACCOUNT_ID", "R2_ACCOUNT_ID"]);
                let r2_ep = |a: &String| format!("https://{a}.r2.cloudflarestorage.com"); let ep = qp.get("endpoint").cloned()
                    .or_else(|| qp.get("account_id").map(r2_ep)).or_else(|| env_ne("R2_ENDPOINT"))
                    .or_else(|| env_ne("AWS_ENDPOINT_URL")).or_else(|| aid.as_ref().map(r2_ep));
                Ok(Self::R2(
                    uri_cfg! { p, R2Config { access_key_id: "access_key_id" => ["R2_ACCESS_KEY_ID", "AWS_ACCESS_KEY_ID"], secret_access_key: "secret_access_key" => ["R2_SECRET_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY"]; bucket: bucket, prefix: prefix, account_id: aid, endpoint: ep } },
                ))
            }
            // BUG-56a: redact credentials/query params in unsupported URI error messages.
            _ => Err(format!(
                "unsupported storage URI '{}' \
                 (expected memory://, file:///..., s3://, gs://, azblob://, oss://, or r2://)",
                redact_storage_uri(uri)
            )),
        }
    }
    /// Scope this storage configuration under a child sub-prefix/subdirectory (e.g., per-LS isolation on a Multi-LS DataNode).
    pub fn with_sub_prefix(&self, segment: &str) -> Self {
        let seg = segment.trim_matches('/');
        if seg.is_empty() { return self.clone(); }
        let join = |base: &str| {
            let b = base.trim_matches('/');
            if b.is_empty() { seg.to_string() } else { format!("{b}/{seg}") }
        };
        match self {
            Self::Memory => Self::Memory,
            Self::LocalFs { root } => Self::LocalFs { root: std::path::Path::new(root).join(seg).to_string_lossy().into_owned() },
            Self::S3(c) => { let mut n = c.clone(); n.prefix = join(&n.prefix); Self::S3(n) }
            Self::Gcs(c) => { let mut n = c.clone(); n.prefix = join(&n.prefix); Self::Gcs(n) }
            Self::Azblob(c) => { let mut n = c.clone(); n.prefix = join(&n.prefix); Self::Azblob(n) }
            Self::Oss(c) => { let mut n = c.clone(); n.prefix = join(&n.prefix); Self::Oss(n) }
            Self::R2(c) => { let mut n = c.clone(); n.prefix = join(&n.prefix); Self::R2(n) }
        }
    }
    /// Canonical normalized storage root identifier used to detect duplicate Primary mounts on the same backing prefix.
    /// Returns `None` for `Memory` stores (each in-memory store instance is isolated).
    pub fn canonical_root_key(&self) -> Option<String> {
        match self {
            Self::Memory => None,
            Self::LocalFs { root } => {
                let p = std::fs::canonicalize(root).unwrap_or_else(|_| std::path::PathBuf::from(root));
                Some(format!("file://{}", p.to_string_lossy().trim_end_matches('/')))
            }
            Self::S3(c) => Some(format!("s3://{}/{}/{}", c.endpoint.as_deref().unwrap_or("").trim_end_matches('/'), c.bucket, c.prefix.trim_matches('/'))),
            Self::Gcs(c) => Some(format!("gcs://{}/{}/{}", c.endpoint.as_deref().unwrap_or("").trim_end_matches('/'), c.bucket, c.prefix.trim_matches('/'))),
            Self::Azblob(c) => Some(format!("azblob://{}/{}/{}", c.endpoint.as_deref().unwrap_or("").trim_end_matches('/'), c.container, c.prefix.trim_matches('/'))),
            Self::Oss(c) => Some(format!("oss://{}/{}/{}", c.endpoint.as_deref().unwrap_or("").trim_end_matches('/'), c.bucket, c.prefix.trim_matches('/'))),
            Self::R2(c) => Some(format!("r2://{}/{}/{}", c.endpoint.as_deref().unwrap_or("").trim_end_matches('/'), c.bucket, c.prefix.trim_matches('/'))),
        }
    }
}
def_cfg! { pub struct EtcdConfig { pub endpoints: Vec<String> = vec!["http://127.0.0.1:2379".into()], pub prefix: String = "/simpledb".into(), pub cell_id: String = "default".into(), pub mode: EtcdCoordMode, pub username: Option<String>, @secret secret pub password: Option<String>, pub tls: Option<ClientTlsConfig>, pub connect_timeout_ms: u64 = 3_000, pub request_timeout_ms: u64 = 2_000, pub keep_alive_interval_ms: u64 = 1_000, #[serde(skip)] pub managed: Option<std::sync::Arc<crate::cluster::ManagedSession>> } }
def_cfg! { pub struct StorageConfig { pub object_store: ObjectStoreConfig = ObjectStoreConfig::Memory, pub local_append_wal: bool, pub group_commit_interval_ms: u64 = 5, pub group_commit_max_bytes: usize = 2 << 20, pub group_commit_tenant_max_bytes: usize = 1 << 20, pub memtable_size_bytes: usize = 16 << 20, pub max_imm_memtables: usize = 4, pub wal_upload_concurrency: usize = 1, pub replicated_wal: bool, pub wal_voters: Option<WalVoters>, pub adaptive_group_commit: bool = true, pub readable_snapshots: bool = true, pub wal_max_pending_transactions: usize = 1024, pub wal_max_pending_bytes: usize = 64 << 20, pub wal_max_pending_tenant_bytes: usize = 32 << 20, pub wal_max_pending_age_ms: u64 = 1_000, pub l0_compaction_trigger: usize = 4, pub l0_slowdown_trigger: usize = 12, pub l0_stop_trigger: usize = 20, pub sst_block_size_bytes: usize = 64 << 10, pub sst_small_whole_read_bytes: usize = 256 << 10, pub bloom_bits_per_key: usize = 10, pub block_cache_bytes: u64 = 256 << 20, pub local_disk_cache_dir: Option<String>, #[serde(default)] pub local_disk_cache_bytes: u64, pub wal_ring_buffer_bytes: usize = 64 << 20, pub gc_grace_period_secs: u64 = 300, pub replica_poll_interval_ms: u64 = 50, pub replica_lsn_wait_timeout_ms: u64 = 250, pub blob_inline_threshold_bytes: usize = 4096, pub compaction_io_limit_bytes_per_sec: u64 = 64 << 20, #[serde(default)] pub compaction_warm_l1_cache: bool, #[serde(default)] pub coordinator: CoordinatorConfig, #[serde(default)] pub dr: Option<crate::dr::DrRuntimeConfig> } }
def_cfg! { pub struct TxnConfig { pub lock_wait_timeout_ms: u64 = 5_000, pub interactive_tx_idle_ttl_secs: u64 = 30, pub idempotency_ttl_secs: u64 = 600, pub write_buffer_spill_threshold_bytes: usize = 16 << 20, pub spill_dir: Option<String> } }
def_cfg! { pub struct AuthConfig { pub auth_enabled: bool, @secret secret pub admin_token: Option<String> } }
def_cfg! { pub struct DiagnosticsConfig { pub slow_query_threshold_ms: u64 = 100, pub max_slow_queries: usize = 256, pub max_audit_events: usize = 512 } }
def_cfg! { pub struct TlsConfig { pub cert_path: String, pub key_path: String, pub client_ca_path: Option<String> } }
def_cfg! { pub struct ClientTlsConfig { pub ca_cert_path: Option<String>, pub client_cert_path: Option<String>, pub client_key_path: Option<String> } }
pub type ClientTlsPemParts = (Option<Vec<u8>>, Option<(Vec<u8>, Vec<u8>)>);
impl ClientTlsConfig {
    pub fn load_pem_parts(&self) -> DbResult<ClientTlsPemParts> {
        let rd = |l, p: &str| { std::fs::read(p).map_err(|e| DbError::Internal(format!("read {l} '{p}': {e}"))) };
        let id = match (&self.client_cert_path, &self.client_key_path) {
            (Some(c), Some(k)) => Some((rd("client cert", c)?, rd("client key", k)?)), (None, None) => None,
            _ => { return Err(DbError::SemanticError("both client_cert_path and client_key_path must be specified together".into())); }
        }; Ok((self.ca_cert_path.as_deref().map(|p| rd("CA", p)).transpose()?, id))
    }
}
def_cfg! { pub struct HaConfig { pub enabled: bool, pub node_id: String = crate::short_id("node-", 8), pub advertise_url: Option<String>, pub lease_ttl_ms: u64 = 3_000, #[serde(default)] pub preferred_wait_ms: u64, pub auto_promote: bool, pub router_url: Option<String>, @secret secret pub router_admin_token: Option<String> } }
def_cfg! { pub struct AuditSinkConfig { pub object_store: Option<ObjectStoreConfig>, pub object_store_prefix: String = "audit".into(), pub webhook_url: Option<String>, @secret secret pub webhook_secret: Option<String>, pub otlp_logs_endpoint: Option<String>, pub flush_interval_ms: u64 = 2_000, pub batch_size: usize = 256 } }
impl AuditSinkConfig {
    def_fns! { pub fn is_enabled(&self) -> bool { self.object_store.is_some() || self.webhook_url.is_some() || self.otlp_logs_endpoint.is_some() } }
}
def_cfg! { pub struct OtelConfig { pub otlp_traces_endpoint: Option<String>, pub service_name: String = "simpledb".into(), pub flush_interval_ms: u64 = 1_000 } }
def_cfg! { pub struct OidcConfig { pub enabled: bool, pub issuer: String, pub audience: Option<String>, pub client_id: Option<String>, pub authorization_endpoint: Option<String>, pub token_endpoint: Option<String>, pub jwks_uri: Option<String>, @secret secret pub hs256_secret: Option<String>, pub static_jwks: Option<serde_json::Value>, pub tenant_claim: String = "tenant".into(), pub roles_claim: String = "roles".into(), pub grants_claim: String = "grants".into(), pub admin_role: Option<String> = Some("simpledb_admin".into()), pub default_role: String = "reader".into(), pub jwks_cache_ttl_secs: u64 = 300, pub clock_skew_secs: u64 = 60, pub scopes: String = "openid profile email".into() } }
def_cfg! { pub struct DistributedConfig { pub enabled: bool, pub tso_mode: TsoMode, pub tso_window_ms: u64 = 3_000, pub tso_batch_wait_us: u64 = 50, pub async_commit: bool = true, pub dr_strict: bool, pub async_commit_max_keys: usize = 256, pub async_commit_max_secondary_bytes: usize = 8_192, pub lock_ttl_ms: u32 = 3_000, pub rebalance_interval_secs: u64, pub auto_split_threshold_bytes: u64, pub auto_split_interval_secs: u64 = 30, pub pitr_retention_secs: u64, pub safe_ts_broadcast_interval_ms: u64 = 50, pub gc_safepoint_interval_secs: u64 = 10, pub default_hash_partitions: u32 = 16, pub broadcast_join_max_bytes: usize = 4 << 20, @secret secret pub internal_auth_token: Option<String> } }
def_cfg! { pub struct NodeFileConfig { pub cell_id: Option<String>, pub storage: Option<StorageConfig>, pub txn: Option<TxnConfig>, pub auth: Option<AuthConfig>, pub oidc: Option<OidcConfig>, pub diagnostics: Option<DiagnosticsConfig>, pub ha: Option<HaConfig>, pub audit_sink: Option<AuditSinkConfig>, pub otel: Option<OtelConfig>, pub tls: Option<TlsConfig>, pub client_tls: Option<ClientTlsConfig>, pub distributed: Option<DistributedConfig> } }
impl NodeFileConfig {
    pub fn load_from_json_file(path: &str) -> DbResult<Self> {
        let s = std::fs::read_to_string(path).map_err(|e| DbError::Internal(format!("read config file '{path}': {e}")))?;
        serde_json::from_str(&s).map_err(|e| DbError::SemanticError(format!("invalid JSON config '{path}': {e}")))
    }
}
