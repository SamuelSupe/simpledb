//! Generated protobuf & `tonic` gRPC definitions for SimpleDB internal transport.
use simpledb_common::config::ClientTlsConfig;
use simpledb_common::{DbError, DbResult};
use std::time::Duration;
use tonic::metadata::{MetadataMap, MetadataValue};
use tonic::transport::{Certificate, Channel, ClientTlsConfig as TonicTlsConfig, Endpoint, Identity};

pub mod v1 { tonic::include_proto!("simpledb.internal.v1"); }

pub use v1::*;
/// gRPC metadata header carrying the internal shared auth token.
pub const GRPC_INTERNAL_TOKEN_HDR: &str = "x-db-internal-token";
/// gRPC metadata header carrying the target LogStream ID on Multi-LS DataNodes.
pub const GRPC_LS_ID_HDR: &str = "x-db-ls-id";
/// gRPC metadata header declaring the internal bincode/proto wire protocol major version.
pub const GRPC_WIRE_VERSION_HDR: &str = "x-db-wire-ver";
/// Current internal wire protocol major version (checked when present; absent = legacy rolling peer).
pub const WIRE_PROTOCOL_VERSION: &str = "2";
/// Maximum gRPC message size (64 MiB, matching `MAX_DIST_RPC_BYTES`).
pub const MAX_GRPC_MSG_BYTES: usize = 64 * 1024 * 1024;
/// Parsed endpoint decomposing `http(s)://host:port[/ls/{ls_id}]` into a shared HTTP/2
/// transport origin and an optional LogStream routing identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LsEndpoint {
    pub origin: String,
    pub ls_id: Option<String>,
}
impl LsEndpoint {
    pub fn parse(url: &str) -> Self {
        let trimmed = url.trim().trim_end_matches('/');
        if let Some(scheme_end) = trimmed.find("://") {
            let after_scheme = scheme_end + 3;
            if let Some(rel_slash) = trimmed[after_scheme..].find('/') {
                let path_start = after_scheme + rel_slash;
                let origin = trimmed[..path_start].to_string();
                let path = &trimmed[path_start..];
                if let Some(rest) = path.strip_prefix("/ls/") {
                    let ls_id = rest.split('/').next().unwrap_or("");
                    if !ls_id.is_empty() {
                        return Self { origin, ls_id: Some(ls_id.to_string()) };
                    }
                }
                return Self { origin, ls_id: None };
            }
        }
        Self { origin: trimmed.to_string(), ls_id: None }
    }
}
/// Attach the optional internal auth token to outgoing tonic request metadata.
pub fn attach_internal_token<T>(req: &mut tonic::Request<T>, token: Option<&str>) {
    if let Some(tok) = token && let Ok(val) = MetadataValue::try_from(tok)
    { req.metadata_mut().insert(GRPC_INTERNAL_TOKEN_HDR, val); }
}
/// Attach the optional target LogStream ID (`x-db-ls-id`) to outgoing tonic request metadata.
pub fn attach_ls_id<T>(req: &mut tonic::Request<T>, ls_id: Option<&str>) {
    if let Some(id) = ls_id.filter(|s| !s.is_empty()) && let Ok(val) = MetadataValue::try_from(id) {
        req.metadata_mut().insert(GRPC_LS_ID_HDR, val);
    }
}
/// Extract the optional target LogStream ID from incoming tonic request metadata.
pub fn extract_ls_id(md: &MetadataMap) -> Option<&str> {
    md.get(GRPC_LS_ID_HDR).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty())
}
/// Attach the current internal wire protocol version to outgoing tonic request metadata.
pub fn attach_wire_version<T>(req: &mut tonic::Request<T>) {
    req.metadata_mut().insert(GRPC_WIRE_VERSION_HDR, MetadataValue::from_static(WIRE_PROTOCOL_VERSION));
}
/// Extract the optional internal wire protocol version from incoming tonic request metadata.
pub fn extract_wire_version(md: &MetadataMap) -> Option<&str> {
    md.get(GRPC_WIRE_VERSION_HDR).and_then(|v| v.to_str().ok()).filter(|s| !s.is_empty())
}
/// Extract the optional internal auth token from incoming tonic request metadata.
pub fn extract_internal_token(md: &MetadataMap) -> Option<&str> {
    if let Some(v) = md.get(GRPC_INTERNAL_TOKEN_HDR).and_then(|v| v.to_str().ok()) { return Some(v); }
    md.get("authorization").and_then(|v| v.to_str().ok()).and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
}
/// Build a configured `tonic::transport::Endpoint` supporting both plaintext HTTP/2 (`h2c`)
/// and TLS/mTLS (`https://`) with adaptive flow control and HTTP/2 keep-alives.
pub fn build_endpoint(url: &str, ctls: Option<&ClientTlsConfig>) -> DbResult<Endpoint> {
    let norm = LsEndpoint::parse(url).origin; let mut ep = Endpoint::from_shared(norm.clone())
        .map_err(|e| DbError::Internal(format!("invalid gRPC endpoint '{norm}': {e}")))?.tcp_nodelay(true)
        .tcp_keepalive(Some(Duration::from_secs(15))).http2_adaptive_window(true)
        .http2_keep_alive_interval(Duration::from_secs(15)).keep_alive_timeout(Duration::from_secs(5))
        .keep_alive_while_idle(true).connect_timeout(Duration::from_secs(3));
    if norm.starts_with("https://") {
        let mut tls = TonicTlsConfig::new().with_enabled_roots(); if let Some(ct) = ctls {
            let (ca, id) = ct.load_pem_parts()?; if let Some(pem) = ca { tls = tls.ca_certificate(Certificate::from_pem(pem)); }
            if let Some((cert, key)) = id { tls = tls.identity(Identity::from_pem(cert, key)); }
        }
        ep = ep.tls_config(tls).map_err(|e| DbError::Internal(format!("configure gRPC TLS for '{norm}': {e}")))?;
    }
    Ok(ep)
}
/// Connect (or lazily create) a multiplexed HTTP/2 gRPC `Channel` for `url`.
pub async fn connect_channel(url: &str, ctls: Option<&ClientTlsConfig>) -> DbResult<Channel> {
    let ep = build_endpoint(url, ctls)?; ep.connect().await.map_err(|e| DbError::ServerBusy(format!("gRPC connect {url}: {e}")))
}
