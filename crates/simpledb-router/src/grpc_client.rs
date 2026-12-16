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
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex as AsyncMutex, mpsc};
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Request, Status, Streaming};

const OLTP_CHANNELS_PER_ORIGIN: usize = 4;

struct OriginChannels {
    oltp: Vec<Channel>,
    bulk: Channel,
    rr: AtomicUsize,
}
impl OriginChannels {
    fn pick_oltp(&self, ls_id: Option<&str>) -> Channel {
        let idx = match ls_id {
            Some(id) => (simpledb_common::fnv1a_64(id.as_bytes()) as usize) % self.oltp.len(),
            None => self.rr.fetch_add(1, Ordering::Relaxed) % self.oltp.len(),
        };
        self.oltp[idx].clone()
    }
}

pub struct GrpcPool {
    channels: DashMap<String, Arc<OriginChannels>>,
    connect_locks: DashMap<String, Arc<AsyncMutex<()>>>,
    skip_until: DashMap<String, Instant>,
    client_tls: Option<ClientTlsConfig>,
    pub unary_total: AtomicU64,
    pub scan_stream_total: AtomicU64,
    pub load_stream_total: AtomicU64,
    pub http_fallback_total: AtomicU64,
}

impl Default for GrpcPool { fn default() -> Self { Self::new(None) } }

impl GrpcPool {
    pub fn new(client_tls: Option<ClientTlsConfig>) -> Self {
        Self {
            channels: DashMap::new(),
            connect_locks: DashMap::new(),
            skip_until: DashMap::new(),
            client_tls,
            unary_total: AtomicU64::new(0),
            scan_stream_total: AtomicU64::new(0),
            load_stream_total: AtomicU64::new(0),
            http_fallback_total: AtomicU64::new(0),
        }
    }
    pub fn client_tls(&self) -> Option<&ClientTlsConfig> { self.client_tls.as_ref() }
    fn client(ch: Channel) -> DistDataServiceClient<Channel> {
        DistDataServiceClient::new(ch).max_decoding_message_size(MAX_GRPC_MSG_BYTES).max_encoding_message_size(MAX_GRPC_MSG_BYTES)
    }
    async fn origin_pool(&self, origin: &str) -> Result<Arc<OriginChannels>, DbError> {
        let norm = origin.trim_end_matches('/');
        if let Some(pool) = self.channels.get(norm) { return Ok(pool.value().clone()); }
        // Singleflight per origin so cold-start bursts do not stampede TLS handshakes.
        let lock = self.connect_locks.entry(norm.to_owned()).or_insert_with(|| Arc::new(AsyncMutex::new(()))).value().clone();
        let _g = lock.lock().await;
        if let Some(pool) = self.channels.get(norm) { return Ok(pool.value().clone()); }
        let mut oltp = Vec::with_capacity(OLTP_CHANNELS_PER_ORIGIN);
        for _ in 0..OLTP_CHANNELS_PER_ORIGIN {
            oltp.push(connect_channel(norm, self.client_tls.as_ref()).await?);
        }
        let bulk = connect_channel(norm, self.client_tls.as_ref()).await?;
        let pool = Arc::new(OriginChannels { oltp, bulk, rr: AtomicUsize::new(0) });
        self.channels.insert(norm.to_owned(), pool.clone());
        Ok(pool)
    }
    fn mark_fallback(&self, origin: &str) {
        let norm = origin.trim_end_matches('/'); self.channels.remove(norm);
        self.skip_until.insert(norm.to_owned(), Instant::now() + Duration::from_secs(10)); self.http_fallback_total.fetch_add(1, Ordering::Relaxed);
    }
    pub fn should_skip_origin(&self, base: &str) -> bool {
        let ep = LsEndpoint::parse(base);
        self.should_skip(&ep.origin)
    }
    fn should_skip(&self, origin: &str) -> bool { self.skip_until.get(origin.trim_end_matches('/')).is_some_and(|u| Instant::now() < *u.value()) }
    async fn try_connect_pool(&self, origin: &str) -> Option<Arc<OriginChannels>> {
        if self.should_skip(origin) { return None; }
        match tokio::time::timeout(Duration::from_secs(3), self.origin_pool(origin)).await {
            Ok(Ok(pool)) => Some(pool), _ => { self.mark_fallback(origin); None }
        }
    }
    fn is_transport_failure(st: &Status) -> bool {
        let msg = st.message();
        msg.contains("transport error") || msg.contains("connection") || msg.contains("broken pipe")
            || msg.contains("reset by peer") || msg.contains("h2 protocol error") || msg.contains("EOF")
    }
    pub async fn try_unary(&self, base: &str, token: Option<&str>, req: &DistRpcReq, timeout: Duration) -> DbResult<Option<DistRpcResp>> {
        let ep = LsEndpoint::parse(base);
        if self.should_skip(&ep.origin) { return Ok(None); }
        let raw_req = bincode::serialize(req).map_err(int_err)?;
        if raw_req.len() as u64 > MAX_DIST_RPC_BYTES {
            return Err(DbError::QueryLimitExceeded(format!("rpc {base} request exceeds {MAX_DIST_RPC_BYTES} bytes ({})", raw_req.len())));
        }
        self.try_unary_bytes(base, token, Bytes::from(raw_req), timeout).await
    }
    pub async fn try_unary_bytes(&self, base: &str, token: Option<&str>, raw_req: Bytes, timeout: Duration) -> DbResult<Option<DistRpcResp>> {
        let ep = LsEndpoint::parse(base);
        if self.should_skip(&ep.origin) { return Ok(None); }
        let Some(pool) = self.try_connect_pool(&ep.origin).await else { return Ok(None); };
        let ch = pool.pick_oltp(ep.ls_id.as_deref());
        let mut g_req = Request::new(DistRpcFrame { payload: raw_req }); g_req.set_timeout(timeout);
        attach_internal_token(&mut g_req, token); attach_ls_id(&mut g_req, ep.ls_id.as_deref()); attach_wire_version(&mut g_req); match Self::client(ch).unary(g_req).await {
            Ok(resp) => {
                self.unary_total.fetch_add(1, Ordering::Relaxed); bincode_decode_rpc::<DbResult<DistRpcResp>>(&resp.into_inner().payload)
                    .map_err(|e| cor_err(format!("gRPC unary dec: {e}")))?.map(Some)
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
                    tonic::Code::ResourceExhausted => Err(DbError::QueryLimitExceeded(st.message().into())),
                    tonic::Code::DeadlineExceeded => Err(busy_err(format!("gRPC {base} deadline exceeded: {}", st.message()))),
                    tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Internal => {
                        if st.message().contains("invalid HTTP/2") || st.message().contains("http2") || st.message().contains("missing content-type") {
                            self.mark_fallback(&ep.origin); return Ok(None);
                        }
                        if Self::is_transport_failure(&st) { self.channels.remove(ep.origin.as_str()); }
                        Err(busy_err(format!("gRPC {base}: {st}")))
                    }
                    _ => Err(busy_err(format!("gRPC {base}: {st}"))),
                }
            }
        }
    }
    pub async fn open_scan_stream(&self, base: &str, token: Option<&str>, req: ScanStreamReq, timeout: Duration) -> DbResult<Option<Streaming<RowChunkFrame>>> {
        let ep = LsEndpoint::parse(base);
        let Some(pool) = self.try_connect_pool(&ep.origin).await else { return Ok(None); };
        let ch = pool.bulk.clone();
        let mut g_req = Request::new(req);
        g_req.set_timeout(timeout); attach_internal_token(&mut g_req, token); attach_ls_id(&mut g_req, ep.ls_id.as_deref()); attach_wire_version(&mut g_req); match Self::client(ch).scan_stream(g_req).await {
            Ok(resp) => { self.scan_stream_total.fetch_add(1, Ordering::Relaxed); Ok(Some(resp.into_inner())) }
            Err(st) => {
                if !st.details().is_empty() && let Ok(db_err) = bincode_decode_rpc::<DbError>(st.details()) {
                    return Err(db_err);
                }
                if st.code() == tonic::Code::Unimplemented {
                    self.mark_fallback(&ep.origin);
                    return Ok(None);
                }
                if Self::is_transport_failure(&st) { self.channels.remove(ep.origin.as_str()); }
                Err(busy_err(format!("gRPC scan_stream {base}: {st}")))
            }
        }
    }
    /// Check whether a gRPC channel is currently available for `base` before consuming bulk
    /// batches into a streaming `load_stream` call (prevents partial-stream fallback from batch 0).
    pub async fn try_connect_origin(&self, base: &str) -> Option<(LsEndpoint, Channel)> {
        let ep = LsEndpoint::parse(base);
        let pool = self.try_connect_pool(&ep.origin).await?;
        Some((ep, pool.bulk.clone()))
    }
    #[allow(clippy::too_many_arguments)]
    pub async fn load_stream_with_channel(
        &self,
        base: &str,
        ep: &LsEndpoint,
        ch: Channel,
        token: Option<&str>,
        rx: mpsc::Receiver<LoadChunkFrame>,
        sent_any: Arc<std::sync::atomic::AtomicBool>,
        timeout: Duration,
    ) -> DbResult<Option<LoadSummary>> {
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
                let already_sent = sent_any.load(Ordering::Acquire);
                match st.code() {
                    tonic::Code::Unimplemented if !already_sent => { self.mark_fallback(&ep.origin); Ok(None) }
                    tonic::Code::Unauthenticated => Err(DbError::Unauthorized(st.message().into())),
                    tonic::Code::PermissionDenied => Err(DbError::Forbidden(st.message().into())),
                    tonic::Code::InvalidArgument => Err(DbError::SemanticError(st.message().into())),
                    tonic::Code::AlreadyExists => Err(DbError::DuplicateKey(st.message().into())),
                    tonic::Code::Aborted => Err(DbError::WriteConflict(st.message().into())),
                    tonic::Code::ResourceExhausted => Err(DbError::QueryLimitExceeded(st.message().into())),
                    tonic::Code::Unavailable | tonic::Code::Unknown | tonic::Code::Internal => {
                        if !already_sent && (st.message().contains("invalid HTTP/2") || st.message().contains("http2") || st.message().contains("missing content-type")) {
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
    pub async fn load_stream(&self, base: &str, token: Option<&str>, chunks: Vec<LoadChunkFrame>, timeout: Duration) -> DbResult<Option<LoadSummary>> {
        let Some((ep, ch)) = self.try_connect_origin(base).await else { return Ok(None); };
        let (tx, rx) = mpsc::channel(8);
        let sent_any = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let sa = sent_any.clone();
        tokio::spawn(async move {
            for c in chunks {
                if tx.send(c).await.is_err() { break; }
                sa.store(true, Ordering::Release);
            }
        });
        self.load_stream_with_channel(base, &ep, ch, token, rx, sent_any, timeout).await
    }
}

struct RouterTsoBackend { state: Arc<RouterState> }
#[tonic::async_trait]
impl TsoBackend for RouterTsoBackend {
    fn check_auth(&self, given: Option<&str>) -> Result<(), Status> {
        let d = self.state.dist.as_ref().ok_or_else(|| Status::unimplemented("distributed TSO not enabled on router"))?;
        verify_tso_token(d.internal_token.as_deref(), self.state.auth_enabled, given)
    }
    fn try_alloc_batch_fast(&self, count: u32) -> Option<DbResult<(GlobalTs, u32)>> {
        self.state.dist.as_ref()?.tso.try_allocate_batch_local_fast(count)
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
