//! Pooled internal `tonic` gRPC client + Router-hosted `TsoService` gRPC server.
use crate::proxy::RouterState;
use crate::{busy_err, cor_err, int_err};
use bytes::Bytes;
use dashmap::DashMap;
use simpledb_common::config::ClientTlsConfig;
use simpledb_common::{DbError, DbResult, GlobalTs};
use simpledb_proto::dist_data_service_client::DistDataServiceClient;
use simpledb_proto::{DistRpcFrame, LoadChunkFrame, LoadSummary, LsEndpoint, MAX_GRPC_MSG_BYTES, RowChunkFrame, ScanStreamReq, attach_internal_token, attach_ls_id, attach_wire_version, connect_channel};
use simpledb_server::grpc::{TsoBackend, build_tso_service_router, verify_tso_token};
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_server::internal_dist::{MAX_DIST_RPC_BYTES, bincode_decode_rpc};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

pub struct GrpcPool {
    channels: DashMap<String, Channel>, skip_until: DashMap<String, Instant>, client_tls: Option<ClientTlsConfig>, pub unary_total: AtomicU64,
    pub scan_stream_total: AtomicU64, pub load_stream_total: AtomicU64, pub http_fallback_total: AtomicU64,
}

impl Default for GrpcPool { fn default() -> Self { Self::new(None) } }

impl GrpcPool {
    pub fn new(client_tls: Option<ClientTlsConfig>) -> Self {
        Self { channels: DashMap::new(), skip_until: DashMap::new(), client_tls, unary_total: AtomicU64::new(0), scan_stream_total: AtomicU64::new(0), load_stream_total: AtomicU64::new(0), http_fallback_total: AtomicU64::new(0) }
    }
    pub fn client_tls(&self) -> Option<&ClientTlsConfig> { self.client_tls.as_ref() }
    fn client(ch: Channel) -> DistDataServiceClient<Channel> {
        DistDataServiceClient::new(ch).max_decoding_message_size(MAX_GRPC_MSG_BYTES).max_encoding_message_size(MAX_GRPC_MSG_BYTES)
    }
    async fn channel_for(&self, origin: &str) -> Result<Channel, DbError> {
        let norm = origin.trim_end_matches('/'); if let Some(ch) = self.channels.get(norm) { return Ok(ch.value().clone()); }
        let ch = connect_channel(norm, self.client_tls.as_ref()).await?; self.channels.insert(norm.to_owned(), ch.clone()); Ok(ch)
    }
    fn mark_fallback(&self, origin: &str) {
        let norm = origin.trim_end_matches('/'); self.channels.remove(norm);
        self.skip_until.insert(norm.to_owned(), Instant::now() + Duration::from_secs(10)); self.http_fallback_total.fetch_add(1, Ordering::Relaxed);
    }
    fn should_skip(&self, origin: &str) -> bool { self.skip_until.get(origin.trim_end_matches('/')).is_some_and(|u| Instant::now() < *u.value()) }
    async fn try_connect(&self, origin: &str) -> Option<Channel> {
        if self.should_skip(origin) { return None; }
        match tokio::time::timeout(Duration::from_secs(3), self.channel_for(origin)).await {
            Ok(Ok(ch)) => Some(ch), _ => { self.mark_fallback(origin); None }
        }
    }
    pub async fn try_unary(&self, base: &str, token: Option<&str>, req: &DistRpcReq, timeout: Duration) -> DbResult<Option<DistRpcResp>> {
        let ep = LsEndpoint::parse(base);
        if self.should_skip(&ep.origin) { return Ok(None); }
        let raw_req = bincode::serialize(req).map_err(int_err)?; if raw_req.len() as u64 > MAX_DIST_RPC_BYTES {
            return Err(DbError::QueryLimitExceeded(format!("rpc {base} request exceeds {MAX_DIST_RPC_BYTES} bytes ({})", raw_req.len())));
        }
        let Some(ch) = self.try_connect(&ep.origin).await else { return Ok(None); };
        let mut g_req = Request::new(DistRpcFrame { payload: Bytes::from(raw_req) }); g_req.set_timeout(timeout);
        attach_internal_token(&mut g_req, token); attach_ls_id(&mut g_req, ep.ls_id.as_deref()); attach_wire_version(&mut g_req); match Self::client(ch).unary(g_req).await {
            Ok(resp) => {
                self.unary_total.fetch_add(1, Ordering::Relaxed); bincode_decode_rpc::<DbResult<DistRpcResp>>(&resp.into_inner().payload)
                    .map_err(|e| cor_err(format!("gRPC unary dec: {e}")))?.map(Some)
            }
            Err(st) => match st.code() {
                tonic::Code::Unimplemented => { self.mark_fallback(&ep.origin); Ok(None) }
                tonic::Code::Unauthenticated => Err(DbError::Unauthorized(st.message().into())),
                tonic::Code::PermissionDenied => Err(DbError::Forbidden(st.message().into())),
                tonic::Code::InvalidArgument => Err(DbError::SemanticError(st.message().into())),
                tonic::Code::ResourceExhausted => Err(DbError::QueryLimitExceeded(st.message().into())),
                tonic::Code::DeadlineExceeded => Err(busy_err(format!("gRPC {base} deadline exceeded: {}", st.message()))),
                tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Internal => {
                    self.channels.remove(ep.origin.as_str());
                    if st.message().contains("invalid HTTP/2") || st.message().contains("http2") || st.message().contains("missing content-type") {
                        self.mark_fallback(&ep.origin); return Ok(None);
                    }
                    Err(busy_err(format!("gRPC {base}: {st}")))
                }
                _ => Err(busy_err(format!("gRPC {base}: {st}"))),
            },
        }
    }
    pub async fn open_scan_stream(&self, base: &str, token: Option<&str>, req: ScanStreamReq, timeout: Duration) -> DbResult<Option<Streaming<RowChunkFrame>>> {
        let ep = LsEndpoint::parse(base);
        let Some(ch) = self.try_connect(&ep.origin).await else { return Ok(None); }; let mut g_req = Request::new(req);
        g_req.set_timeout(timeout); attach_internal_token(&mut g_req, token); attach_ls_id(&mut g_req, ep.ls_id.as_deref()); attach_wire_version(&mut g_req); match Self::client(ch).scan_stream(g_req).await {
            Ok(resp) => { self.scan_stream_total.fetch_add(1, Ordering::Relaxed); Ok(Some(resp.into_inner())) }
            Err(st) if st.code() == tonic::Code::Unimplemented => { self.mark_fallback(&ep.origin); Ok(None) }
            Err(st) => { self.channels.remove(ep.origin.as_str()); Err(busy_err(format!("gRPC scan_stream {base}: {st}"))) }
        }
    }
    pub async fn load_stream(&self, base: &str, token: Option<&str>, chunks: Vec<LoadChunkFrame>, timeout: Duration) -> DbResult<Option<LoadSummary>> {
        let ep = LsEndpoint::parse(base);
        let Some(ch) = self.try_connect(&ep.origin).await else { return Ok(None); };
        let (tx, rx) = mpsc::channel(8);
        tokio::spawn(async move { for c in chunks { if tx.send(c).await.is_err() { break; } } });
        let mut g_req = Request::new(ReceiverStream::new(rx));
        g_req.set_timeout(timeout);
        attach_internal_token(&mut g_req, token);
        attach_ls_id(&mut g_req, ep.ls_id.as_deref());
        attach_wire_version(&mut g_req);
        match Self::client(ch).load_stream(g_req).await {
            Ok(resp) => {
                self.load_stream_total.fetch_add(1, Ordering::Relaxed);
                Ok(Some(resp.into_inner()))
            }
            Err(st) => {
                if !st.details().is_empty() && let Ok(db_err) = bincode_decode_rpc::<DbError>(st.details()) {
                    return Err(db_err);
                }
                match st.code() {
                    tonic::Code::Unimplemented => { self.mark_fallback(&ep.origin); Ok(None) }
                    tonic::Code::Unauthenticated => Err(DbError::Unauthorized(st.message().into())),
                    tonic::Code::PermissionDenied => Err(DbError::Forbidden(st.message().into())),
                    tonic::Code::InvalidArgument => Err(DbError::SemanticError(st.message().into())),
                    tonic::Code::AlreadyExists => Err(DbError::DuplicateKey(st.message().into())),
                    tonic::Code::Aborted => Err(DbError::WriteConflict(st.message().into())),
                    tonic::Code::ResourceExhausted => Err(DbError::QueryLimitExceeded(st.message().into())),
                    tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Internal => {
                        self.channels.remove(ep.origin.as_str());
                        if st.message().contains("invalid HTTP/2") || st.message().contains("http2") || st.message().contains("missing content-type") {
                            self.mark_fallback(&ep.origin);
                            return Ok(None);
                        }
                        Err(busy_err(format!("gRPC load_stream {base}: {st}")))
                    }
                    _ => Err(busy_err(format!("gRPC load_stream {base}: {st}"))),
                }
            }
        }
    }
}

struct RouterTsoBackend { state: Arc<RouterState> }
#[tonic::async_trait]
impl TsoBackend for RouterTsoBackend {
    fn check_auth(&self, given: Option<&str>) -> Result<(), Status> {
        let d = self.state.dist.as_ref().ok_or_else(|| Status::unimplemented("distributed TSO not enabled on router"))?;
        verify_tso_token(d.internal_token.as_deref(), self.state.auth_enabled, given)
    }
    async fn alloc_batch(&self, count: u32) -> DbResult<(GlobalTs, u32)> {
        let d = self.state.dist.as_ref().ok_or_else(|| DbError::Internal("distributed TSO not enabled".into()))?;
        d.tso.allocate_batch_local(count).await
    }
    async fn advance_min_ts(&self, min_ts: u64) -> DbResult<()> {
        let d = self.state.dist.as_ref().ok_or_else(|| DbError::Internal("distributed TSO not enabled".into()))?;
        d.tso.try_advance_local(min_ts).await
    }
}

pub fn build_router_grpc_router(state: Arc<RouterState>) -> axum::Router { build_tso_service_router(Arc::new(RouterTsoBackend { state })) }
