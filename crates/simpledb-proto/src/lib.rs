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
/// Maximum gRPC message size (64 MiB, matching `MAX_DIST_RPC_BYTES`).
pub const MAX_GRPC_MSG_BYTES: usize = 64 * 1024 * 1024;
/// Attach the optional internal auth token to outgoing tonic request metadata.
pub fn attach_internal_token<T>(req: &mut tonic::Request<T>, token: Option<&str>) {
    if let Some(tok) = token && let Ok(val) = MetadataValue::try_from(tok)
    { req.metadata_mut().insert(GRPC_INTERNAL_TOKEN_HDR, val); }
}
/// Extract the optional internal auth token from incoming tonic request metadata.
pub fn extract_internal_token(md: &MetadataMap) -> Option<&str> {
    if let Some(v) = md.get(GRPC_INTERNAL_TOKEN_HDR).and_then(|v| v.to_str().ok()) { return Some(v); }
    md.get("authorization").and_then(|v| v.to_str().ok()).and_then(|s| s.strip_prefix("Bearer ").or_else(|| s.strip_prefix("bearer ")))
}
/// Build a configured `tonic::transport::Endpoint` supporting both plaintext HTTP/2 (`h2c`)
/// and TLS/mTLS (`https://`) with adaptive flow control and HTTP/2 keep-alives.
pub fn build_endpoint(url: &str, ctls: Option<&ClientTlsConfig>) -> DbResult<Endpoint> {
    let norm = url.trim_end_matches('/').to_string(); let mut ep = Endpoint::from_shared(norm.clone())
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
