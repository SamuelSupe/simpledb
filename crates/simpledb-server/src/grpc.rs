//! Multiplexed `tonic` gRPC internal services sharing the node's HTTP/2 `--listen` port.
use crate::internal_dist::wire::{DistRpcReq, DistRpcResp, TableTarget};
use crate::internal_dist::{DistRpcWire, MAX_DIST_RPC_BYTES, bincode_decode_rpc, chk_gc_sp, execute_dist_rpc_wire, load_generation_rows, resolve_tbl, resolve_tenant, scan_row_page_bounded, verify_internal_token};
use crate::server::AppState;
use crate::tls::wait_shutdown;
use bincode::Options as _;
use bytes::Bytes;
use futures::StreamExt;
use simpledb_catalog::TableSchema;
use simpledb_common::{DbError, DbResult, NodeRole, Row};
use simpledb_proto::dist_data_service_server::{DistDataService, DistDataServiceServer};
use simpledb_proto::replication_service_server::{ReplicationService, ReplicationServiceServer};
use simpledb_proto::tso_service_server::{TsoService, TsoServiceServer};
use simpledb_proto::{DistRpcFrame, LoadChunkFrame, LoadSummary, MAX_GRPC_MSG_BYTES, ReplSubscribeReq, RowChunkFrame, ScanStreamReq, TsoBatchReq, TsoBatchResp, WIRE_PROTOCOL_VERSION, WalPushFrame, extract_internal_token, extract_wire_version, tso_batch_req};
use simpledb_sql::dist_cell::join::JoinScan;
use simpledb_storage::StorageEngine;
use simpledb_tso::TsoServer;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{BroadcastStream, ReceiverStream, errors::BroadcastStreamRecvError};
use tonic::{Request, Response, Status, Streaming};
const WAL_CHUNK_BYTES: usize = 256 * 1024;
const DEFAULT_SCAN_CHUNK_BYTES: usize = 512 * 1024;
type BoxStream<T> = Pin<Box<dyn futures::Stream<Item = Result<T, Status>> + Send + 'static>>;

fn bincode_encode<T: serde::Serialize>(v: &T) -> Result<Bytes, Status> {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_DIST_RPC_BYTES)
        .serialize(v).map(Bytes::from).map_err(|e| Status::internal(format!("bincode encode: {e}")))
}

fn db_err_to_status(e: DbError) -> Status {
    let details = bincode_encode(&e).unwrap_or_default();
    let msg = e.to_string();
    let code = match &e {
        DbError::Unauthorized(_) => tonic::Code::Unauthenticated,
        DbError::Forbidden(_) => tonic::Code::PermissionDenied,
        DbError::SemanticError(_) | DbError::SyntaxError(_) => tonic::Code::InvalidArgument,
        DbError::DuplicateKey(_) | DbError::TableExists(_) | DbError::IndexExists(_) => tonic::Code::AlreadyExists,
        DbError::WriteConflict(_) | DbError::TransactionAborted(_) | DbError::StalePartitionEpoch { .. } | DbError::KeyLocked { .. } => tonic::Code::Aborted,
        DbError::QueryLimitExceeded(_) | DbError::StorageQuotaExceeded(_) => tonic::Code::ResourceExhausted,
        DbError::TableNotFound(_) | DbError::TenantNotFound(_) | DbError::TransactionNotFound(_) => tonic::Code::NotFound,
        DbError::ServerBusy(_) | DbError::TsoUnavailable(_) | DbError::ReplicaStale { .. } => tonic::Code::Unavailable,
        _ => tonic::Code::Internal,
    };
    Status::with_details(code, msg, details)
}
#[allow(clippy::too_many_arguments)]
fn wal_frame(wal_seq: u64, commit_lsn: u64, manifest_id: u64, writer_epoch: u64, wal_bytes: Bytes, chunk_index: u32, total_chunks: u32, lagged: bool, (primary_safe_ts, safe_ts_req_lsn, gc_safepoint): (u64, u64, u64)) -> WalPushFrame {
    WalPushFrame { wal_seq, commit_lsn, manifest_id, writer_epoch, wal_bytes, chunk_index, total_chunks, lagged, primary_safe_ts, safe_ts_req_lsn, gc_safepoint }
}
fn verify_wire_version(md: &tonic::metadata::MetadataMap) -> Result<(), Status> {
    if let Some(ver) = extract_wire_version(md) && ver != WIRE_PROTOCOL_VERSION {
        return Err(Status::failed_precondition(format!(
            "internal wire protocol mismatch: peer sent v{ver}, node expects v{WIRE_PROTOCOL_VERSION}"
        )));
    }
    Ok(())
}

#[derive(Clone)]
struct DistDataSvc { state: Arc<AppState> }
#[tonic::async_trait]
impl DistDataService for DistDataSvc {
    type ScanStreamStream = BoxStream<RowChunkFrame>;
    async fn unary(&self, request: Request<DistRpcFrame>) -> Result<Response<DistRpcFrame>, Status> {
        verify_wire_version(request.metadata())?;
        let tok = extract_internal_token(request.metadata());
        let wire_res: DbResult<DistRpcWire> = match verify_internal_token(&self.state, tok) {
            Err(e) => Err(e), Ok(()) => match bincode_decode_rpc::<DistRpcReq>(&request.into_inner().payload) {
                Ok(req) => execute_dist_rpc_wire(self.state.clone(), req).await, Err(e) => Err(e),
            },
        };
        let payload = match wire_res {
            Ok(DistRpcWire::PreEncodedOk(bs)) => bs,
            Ok(DistRpcWire::Resp(r)) => bincode_encode(&Ok::<DistRpcResp, DbError>(r))?,
            Err(e) => bincode_encode(&Err::<DistRpcResp, DbError>(e))?,
        };
        Ok(Response::new(DistRpcFrame { payload }))
    }
    async fn scan_stream(&self, request: Request<ScanStreamReq>) -> Result<Response<Self::ScanStreamStream>, Status> {
        verify_wire_version(request.metadata())?;
        verify_internal_token(&self.state, extract_internal_token(request.metadata())).map_err(db_err_to_status)?; let req = request.into_inner();
        let target: TableTarget = bincode_decode_rpc(&req.target_bincode).map_err(db_err_to_status)?;
        let join_scan: Option<JoinScan> = (!req.join_scan_bincode.is_empty()).then(|| bincode_decode_rpc(&req.join_scan_bincode).map_err(db_err_to_status)).transpose()?;
        let mut cursor = (!req.after_key.is_empty()).then_some(req.after_key);
        let chunk_target = if req.chunk_bytes == 0 { DEFAULT_SCAN_CHUNK_BYTES } else { (req.chunk_bytes as usize).clamp(16 * 1024, 4 * 1024 * 1024) };
        let (state, rts, wait_ms) = (self.state.clone(), req.read_ts, req.wait_ms); let (tx, rx) = mpsc::channel::<Result<RowChunkFrame, Status>>(8);
        tokio::spawn(async move {
            let run: DbResult<()> = async {
                let rt = state.current_runtime();
                if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) { return Err(crate::busy_err("primary fenced")); }
                let store = rt.sql.storage();
                let _snap_pin = rt.sql.txn_manager().pin_read_snapshot();
                if rt.role == NodeRole::Replica && rts > 0 && store.safe_ts() < rts {
                    if wait_ms > 0 && let Some(mut safe_rx) = store.subscribe_safe_ts() {
                        let _ = tokio::time::timeout(Duration::from_millis(wait_ms.min(500)), safe_rx.wait_for(|&cur| cur >= rts)).await;
                    }
                    if store.safe_ts() < rts { return Err(DbError::ReplicaStale { local_lsn: store.safe_ts(), required_lsn: rts }); }
                }
                chk_gc_sp(store.as_ref(), rts)?;
                if rt.role == NodeRole::Primary {
                    store.ensure_external_read_durable(store.visible_lsn()).await?;
                }
                let (ten, schema, mut cat_meta) = {
                    let _sr = rt.control.schema_gate.read().await;
                    let (t, s) = resolve_tbl(&rt, &target).await?;
                    let cm = (store.tenant_catalog_meta(t.tenant_id), store.tenant_catalog_meta(0));
                    (t, s, cm)
                };
                let schema_ep = schema.partition.as_ref().map_or(0, |p| p.epoch);
                let compiled_join = join_scan.as_ref().map(|js| js.compile(&schema)).transpose()?;
                let stream_deadline = std::time::Instant::now() + Duration::from_secs(300);
                let (mut out_rows, mut out_bytes, mut last_key) = (Vec::<Row>::new(), 0usize, Bytes::new()); loop {
                    if tx.is_closed() { return Ok(()); }
                    if std::time::Instant::now() >= stream_deadline {
                        return Err(DbError::QueryLimitExceeded("gRPC scan_stream deadline exceeded".into()));
                    }
                    // Phase F3b + Stage 1: Re-validate fence, GC safepoint, and schema epoch inside
                    // each per-chunk `schema_gate.read()` section, skipping redundant catalog/auth
                    // lookups whenever `tenant_catalog_meta` is unchanged.
                    let (page, next) = {
                        let _sr = rt.control.schema_gate.read().await;
                        if rt.role == NodeRole::Primary && state.is_primary_fenced(&rt) {
                            return Err(crate::busy_err("primary fenced"));
                        }
                        chk_gc_sp(store.as_ref(), rts)?;
                        let cur_meta = (store.tenant_catalog_meta(ten.tenant_id), store.tenant_catalog_meta(0));
                        if cur_meta != cat_meta {
                            let (_, live_schema) = resolve_tbl(&rt, &target).await?;
                            let live_ep = live_schema.partition.as_ref().map_or(0, |p| p.epoch);
                            if live_schema.table_id != schema.table_id
                                || live_schema.schema_version != schema.schema_version
                                || live_ep != schema_ep
                            {
                                return Err(DbError::WriteConflict("schema changed during scan_stream".into()));
                            }
                            cat_meta = cur_meta;
                        }
                        let (pk_range, needed_mask) = match compiled_join {
                            Some(ref cj) => (cj.pk_range(), cj.needed_mask()),
                            None => (None, None),
                        };
                        scan_row_page_bounded(store, &schema, ten.tenant_id, rts, cursor.clone(), pk_range, needed_mask, None, compiled_join.as_ref()).await?
                    };
                    if let Some(ref nk) = next { last_key = nk.clone(); }
                    for r in page { out_bytes = out_bytes.saturating_add(simpledb_sql::qos::approx_row_bytes(&r) as usize); out_rows.push(r); }
                    let done = next.is_none(); if done && rt.role == NodeRole::Primary {
                        if state.is_primary_fenced(&rt) { return Err(crate::busy_err("primary fenced")); }
                        rt.control.persist_read_ts_floor(store.as_ref(), rts).await?; store.ensure_external_read_durable(store.visible_lsn()).await?;
                    }
                    if done || out_bytes >= chunk_target {
                        let rows_bincode = bincode_encode(&out_rows).map_err(|s| DbError::Internal(s.to_string()))?; out_rows.clear(); out_bytes = 0;
                        let frame = RowChunkFrame { rows_bincode, last_key: if done { Bytes::new() } else { last_key.clone() }, done, error_bincode: Bytes::new() };
                        if tx.send(Ok(frame)).await.is_err() { return Ok(()); }
                    }
                    if done { break; }
                    cursor = next;
                }
                Ok(())
            }.await; if let Err(e) = run {
                let msg = match bincode_encode(&e) {
                    Ok(error_bincode) => Ok(RowChunkFrame { rows_bincode: Bytes::new(), last_key: Bytes::new(), done: false, error_bincode }),
                    Err(_) => Err(db_err_to_status(e)),
                }; let _ = tx.send(msg).await;
            }
        }); Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
    async fn load_stream(&self, request: Request<Streaming<LoadChunkFrame>>) -> Result<Response<LoadSummary>, Status> {
        verify_wire_version(request.metadata())?;
        verify_internal_token(&self.state, extract_internal_token(request.metadata())).map_err(db_err_to_status)?;
        let rt = self.state.current_runtime();
        if rt.role != NodeRole::Primary { return Err(Status::failed_precondition("LoadStream requires Primary node")); }
        if self.state.is_primary_fenced(&rt) { return Err(Status::unavailable("primary fenced — retry")); }
        if let Some(p) = &rt.primary_storage { p.wait_for_wal_progress().await; }
        let (mut stream, mut cached_schema, mut rows_loaded, mut high_ts, mut sealed_job_id) = (request.into_inner(), None::<TableSchema>, 0u64, 0u64, 0u64);
        let stream_deadline = std::time::Instant::now() + Duration::from_secs(300);
        loop {
            if std::time::Instant::now() >= stream_deadline {
                return Err(Status::deadline_exceeded("LoadStream overall deadline exceeded"));
            }
            let chunk = match tokio::time::timeout(Duration::from_secs(30), stream.next()).await {
                Ok(Some(res)) => res?,
                Ok(None) => break,
                Err(_) => return Err(Status::deadline_exceeded("LoadStream chunk read timed out")),
            };
            if self.state.is_primary_fenced(&rt) { return Err(Status::unavailable("primary fenced — retry")); }
            if !chunk.schema_bincode.is_empty() {
                cached_schema = Some(bincode_decode_rpc(&chunk.schema_bincode).map_err(db_err_to_status)?);
            }
            let Some(ref schema) = cached_schema else {
                return Err(Status::invalid_argument("first LoadChunkFrame must include TableSchema"));
            };
            // Phase F3b: Require a non-zero `ddl_job_id` on every chunk, enforce strict equality,
            // and re-check `seal_ddl` under `schema_gate.read()` on EVERY chunk (preventing zombie
            // writes after a mid-stream DDL abort/rollback) while pinning snapshots only per chunk.
            if chunk.ddl_job_id == 0 {
                return Err(Status::invalid_argument("LoadStream chunk missing required ddl_job_id"));
            }
            if sealed_job_id == 0 {
                sealed_job_id = chunk.ddl_job_id;
            } else if chunk.ddl_job_id != sealed_job_id {
                return Err(Status::invalid_argument("inconsistent ddl_job_id across LoadStream chunks"));
            }
            let rows: Vec<Row> = bincode_decode_rpc(&chunk.rows_bincode).map_err(db_err_to_status)?;
            if rows.is_empty() { continue; }
            let _snap_pin = rt.sql.txn_manager().pin_read_snapshot();
            let _sr = rt.control.schema_gate.read().await;
            crate::dist_control::seal_ddl(rt.sql.storage().as_ref(), sealed_job_id, true).await.map_err(db_err_to_status)?;
            let ten = resolve_tenant(&rt, &chunk.tenant_slug).await.map_err(db_err_to_status)?;
            let target_cell = if chunk.cell_id.is_empty() { self.state.cell_id.as_str() } else { chunk.cell_id.as_str() };
            let eff_start = chunk.start_ts.max(high_ts);
            let (cts, n, _) = load_generation_rows(&rt, &ten, schema.clone(), target_cell, eff_start, rows, false)
                .await
                .map_err(db_err_to_status)?;
            high_ts = high_ts.max(cts);
            rows_loaded = rows_loaded.saturating_add(n);
        }
        Ok(Response::new(LoadSummary { rows_loaded, visible_lsn: rt.sql.storage().visible_lsn(), high_commit_ts: high_ts }))
    }
}
#[derive(Clone)]
struct ReplicationSvc { state: Arc<AppState> }
#[tonic::async_trait]
impl ReplicationService for ReplicationSvc {
    type SubscribeWalStream = BoxStream<WalPushFrame>;
    async fn subscribe_wal(&self, request: Request<ReplSubscribeReq>) -> Result<Response<Self::SubscribeWalStream>, Status> {
        verify_wire_version(request.metadata())?;
        verify_internal_token(&self.state, extract_internal_token(request.metadata())).map_err(db_err_to_status)?;
        let rt = self.state.current_runtime();
        let Some(primary) = rt.primary_storage.clone() else { return Err(Status::failed_precondition("node is not Primary")); };
        if self.state.is_primary_fenced(&rt) { return Err(Status::unavailable("primary fenced")); }
        let (ha_demoted, mut sd) = (self.state.ha_demoted.clone(), self.state.shutdown_rx.clone());
        let (mut wal_rx, mut hint_rx) = (BroadcastStream::new(primary.subscribe_replication()), primary.subscribe_safe_ts_hint());
        let (tx, rx) = mpsc::channel::<Result<WalPushFrame, Status>>(32); tokio::spawn(async move {
            let mut tick = crate::skip_interval(Duration::from_secs(10));
            while !*sd.borrow() && !ha_demoted.load(Ordering::Acquire) && !primary.is_fenced() {
                let maybe_frames: Option<Vec<WalPushFrame>> = tokio::select! {
                    biased; _ = wait_shutdown(&mut sd) => None, item = wal_rx.next() => match item {
                        None => None, Some(Ok(ev)) => {
                            let h = *hint_rx.borrow();
                            // Phase E2: When WAL payload exceeds inline SSE threshold (256 KiB), pull
                            // it directly from Primary's in-memory WAL ring buffer and stream it in
                            // 256 KiB gRPC chunks instead of forcing Replicas back to S3.
                            let raw_opt = ev.inline_wal_bytes.or_else(|| (ev.wal_seq > 0).then(|| primary.get_wal_from_ring(ev.wal_seq)).flatten());
                            Some(match raw_opt {
                                Some(raw) if raw.len() > WAL_CHUNK_BYTES => {
                                    let total = raw.len().div_ceil(WAL_CHUNK_BYTES) as u32; (0..total).map(|idx| {
                                        let lo = (idx as usize) * WAL_CHUNK_BYTES;
                                        wal_frame(ev.wal_seq, ev.commit_lsn, ev.manifest_id, ev.writer_epoch, raw.slice(lo..(lo + WAL_CHUNK_BYTES).min(raw.len())), idx, total, false, h)
                                    }).collect()
                                }
                                Some(raw) => vec![wal_frame(ev.wal_seq, ev.commit_lsn, ev.manifest_id, ev.writer_epoch, raw, 0, 1, false, h)],
                                None => vec![wal_frame(ev.wal_seq, ev.commit_lsn, ev.manifest_id, ev.writer_epoch, Bytes::new(), 0, 0, false, h)],
                            })
                        }
                        Some(Err(BroadcastStreamRecvError::Lagged(_))) => Some(vec![wal_frame(0, primary.visible_lsn(), 0, primary.writer_epoch(), Bytes::new(), 0, 0, true, (0, 0, 0))]),
                    }, changed = hint_rx.changed() => if changed.is_err() { None } else {
                        let h = *hint_rx.borrow_and_update();
                        Some(if h.0 == 0 && h.2 == 0 { Vec::new() } else { vec![wal_frame(0, primary.visible_lsn(), 0, primary.writer_epoch(), Bytes::new(), 0, 0, false, h)] })
                    },
                    _ = tick.tick() => Some(vec![wal_frame(0, primary.visible_lsn(), 0, primary.writer_epoch(), Bytes::new(), 0, 0, false, *hint_rx.borrow())]),
                }; let Some(frames) = maybe_frames else { break };
                for frame in frames {
                    tokio::select! {
                        biased;
                        _ = wait_shutdown(&mut sd) => return,
                        r = tokio::time::timeout(Duration::from_secs(5), tx.send(Ok(frame))) => {
                            if !matches!(r, Ok(Ok(()))) { return; }
                        }
                    }
                }
            }
        }); Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

pub fn build_cell_grpc_router(state: Arc<AppState>) -> axum::Router {
    let dist = DistDataServiceServer::new(DistDataSvc { state: state.clone() })
        .max_decoding_message_size(MAX_GRPC_MSG_BYTES).max_encoding_message_size(MAX_GRPC_MSG_BYTES);
    let repl = ReplicationServiceServer::new(ReplicationSvc { state })
        .max_decoding_message_size(MAX_GRPC_MSG_BYTES).max_encoding_message_size(MAX_GRPC_MSG_BYTES);
    tonic::service::Routes::new(dist).add_service(repl).into_axum_router()
}
/// Shared backend abstraction for standalone and router-hosted gRPC `TsoService`.
#[tonic::async_trait]
pub trait TsoBackend: Send + Sync + 'static {
    fn check_auth(&self, given: Option<&str>) -> Result<(), Status>;
    fn try_alloc_batch_fast(&self, _count: u32) -> Option<DbResult<(simpledb_common::GlobalTs, u32)>> { None }
    async fn alloc_batch(&self, count: u32) -> DbResult<(simpledb_common::GlobalTs, u32)>;
    async fn advance_min_ts(&self, min_ts: u64) -> DbResult<()>;
}

pub fn verify_tso_token(admin_token: Option<&str>, auth_enabled: bool, given: Option<&str>) -> Result<(), Status> {
    match admin_token {
        Some("") => Err(Status::unauthenticated("internal TSO disabled: empty admin_token")),
        Some(exp) if !crate::match_secret(Some(exp), given) => Err(Status::unauthenticated("invalid internal TSO auth token")),
        None if auth_enabled => Err(Status::unauthenticated("internal TSO disabled: admin_token required when auth is enabled")), _ => Ok(()),
    }
}

fn tso_err(req_id: u64, e: DbError) -> TsoBatchResp {
    let error_code = match e { DbError::SemanticError(_) => 400, _ => 503 };
    TsoBatchResp { req_id, ts: 0, count: 0, error: e.to_string(), error_code }
}

struct GenericTsoSvc<B>(Arc<B>);
#[tonic::async_trait]
impl<B: TsoBackend> TsoService for GenericTsoSvc<B> {
    type StreamTsoStream = BoxStream<TsoBatchResp>;
    async fn stream_tso(&self, request: Request<Streaming<TsoBatchReq>>) -> Result<Response<Self::StreamTsoStream>, Status> {
        verify_wire_version(request.metadata())?;
        self.0.check_auth(extract_internal_token(request.metadata()))?; let (mut inbound, backend) = (request.into_inner(), self.0.clone());
        let (tx, rx) = mpsc::channel::<Result<TsoBatchResp, Status>>(64);
        let slow_sem = Arc::new(tokio::sync::Semaphore::new(16));
        tokio::spawn(async move {
            while let Some(Ok(req)) = inbound.next().await {
                match req.op {
                    Some(tso_batch_req::Op::AllocCount(c)) => {
                        let clamped = c.clamp(1, 65_536);
                        if let Some(fast) = backend.try_alloc_batch_fast(clamped) {
                            let resp = match fast {
                                Ok((ts, count)) => TsoBatchResp { req_id: req.req_id, ts: ts.as_u64(), count, error: String::new(), error_code: 0 },
                                Err(e) => tso_err(req.req_id, e),
                            };
                            if tx.send(Ok(resp)).await.is_err() { break; }
                        } else {
                            let Ok(permit) = slow_sem.clone().acquire_owned().await else { break; };
                            let (b, tx_c, req_id) = (backend.clone(), tx.clone(), req.req_id);
                            tokio::spawn(async move {
                                let _p = permit;
                                let resp = match b.alloc_batch(clamped).await {
                                    Ok((ts, count)) => TsoBatchResp { req_id, ts: ts.as_u64(), count, error: String::new(), error_code: 0 },
                                    Err(e) => tso_err(req_id, e),
                                };
                                let _ = tx_c.send(Ok(resp)).await;
                            });
                        }
                    }
                    Some(tso_batch_req::Op::AdvanceMinTs(min_ts)) => {
                        let Ok(permit) = slow_sem.clone().acquire_owned().await else { break; };
                        let (b, tx_c, req_id) = (backend.clone(), tx.clone(), req.req_id);
                        tokio::spawn(async move {
                            let _p = permit;
                            let resp = match b.advance_min_ts(min_ts).await {
                                Ok(()) => TsoBatchResp { req_id, ts: min_ts, count: 0, error: String::new(), error_code: 0 },
                                Err(e) => tso_err(req_id, e),
                            };
                            let _ = tx_c.send(Ok(resp)).await;
                        });
                    }
                    None => {
                        let resp = TsoBatchResp { req_id: req.req_id, ts: 0, count: 0, error: "empty TsoBatchReq op".into(), error_code: 400 };
                        if tx.send(Ok(resp)).await.is_err() { break; }
                    }
                }
            }
        }); Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

pub fn build_tso_service_router<B: TsoBackend>(backend: Arc<B>) -> axum::Router {
    tonic::service::Routes::new(TsoServiceServer::new(GenericTsoSvc(backend))).into_axum_router()
}

struct StandaloneTsoBackend { server: Arc<TsoServer>, admin_token: Option<String>, auth_enabled: bool }
#[tonic::async_trait]
impl TsoBackend for StandaloneTsoBackend {
    fn check_auth(&self, given: Option<&str>) -> Result<(), Status> { verify_tso_token(self.admin_token.as_deref(), self.auth_enabled, given) }
    fn try_alloc_batch_fast(&self, count: u32) -> Option<DbResult<(simpledb_common::GlobalTs, u32)>> { self.server.try_allocate_batch_fast(count) }
    async fn alloc_batch(&self, count: u32) -> DbResult<(simpledb_common::GlobalTs, u32)> { self.server.allocate_batch(count).await }
    async fn advance_min_ts(&self, min_ts: u64) -> DbResult<()> { self.server.advance_durable(simpledb_common::GlobalTs(min_ts)).await }
}

pub fn build_standalone_tso_grpc_router(server: Arc<TsoServer>, admin_token: Option<String>, auth_enabled: bool) -> axum::Router {
    build_tso_service_router(Arc::new(StandaloneTsoBackend { server, admin_token, auth_enabled }))
}
