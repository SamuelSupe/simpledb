//! Execute CellTask against an already fenced view of exactly one data group.
//! Only peers authenticated by the internal transport can supply a physical schema.
use super::*;
use crate::internal_dist::{
    bincode_decode_rpc,
    wire::{DistReadOp, DistRpcResp, TableTarget},
};
use bytes::Bytes;
use simpledb_catalog::TableSchema;
use simpledb_common::{Privilege, TenantContext};
use simpledb_sql::{cell_task, dist_cell::CellBudget, partial_agg};
use simpledb_storage::{
    StorageEngine,
    engine::native::{DataView, gate::Access},
};

fn check(t: &TenantContext, target: &TableTarget, schema: &TableSchema) -> DbResult<()> {
    if t.tenant_slug != target.tenant
        || target.table != schema.name
        || target.stamp
            != Some((
                schema.table_id,
                schema.schema_version,
                schema
                    .partition
                    .as_ref()
                    .ok_or(DbError::WriterFenced)?
                    .epoch,
            ))
    {
        return Err(DbError::WriterFenced);
    }
    t.check_privilege(&target.db, Some(&target.table), Privilege::Select)
}
static OLAP_COMPUTE_SLOTS: std::sync::OnceLock<tokio::sync::Semaphore> =
    std::sync::OnceLock::new();
static OLAP_RUNTIME: std::sync::OnceLock<tokio::runtime::Runtime> = std::sync::OnceLock::new();

type CachedCtx = Arc<(TenantContext, Arc<TableSchema>, Option<Arc<TableSchema>>)>;
static CTX_DECODE_CACHE: std::sync::OnceLock<
    parking_lot::Mutex<std::collections::HashMap<u64, (Bytes, CachedCtx)>>,
> = std::sync::OnceLock::new();
type JoinScanCacheKey = (
    simpledb_common::TenantId,
    u32,
    u32,
    u64,
    simpledb_sql::dist_cell::join::JoinScan,
);
type JoinScanCacheMap = std::collections::HashMap<JoinScanCacheKey, Arc<simpledb_sql::dist_cell::join::CompiledJoinScan>>;
static JOIN_SCAN_CACHE: std::sync::OnceLock<parking_lot::Mutex<JoinScanCacheMap>> = std::sync::OnceLock::new();

fn olap_compute_semaphore() -> &'static tokio::sync::Semaphore {
    OLAP_COMPUTE_SLOTS.get_or_init(|| {
        let permits = std::thread::available_parallelism()
            .map(|n| n.get().clamp(4, 32))
            .unwrap_or(8);
        tokio::sync::Semaphore::new(permits)
    })
}

/// Wave 5B.2: Dedicated multi-threaded OLAP compute runtime isolated from the Raft/OLTP
/// Tokio workers so heavy vectorized scans & decompression never starve Raft heartbeats.
pub fn olap_runtime() -> &'static tokio::runtime::Runtime {
    OLAP_RUNTIME.get_or_init(|| {
        let threads = std::env::var("SIMPLEDB_OLAP_THREADS")
            .ok()
            .and_then(|s| s.parse::<usize>().ok())
            .unwrap_or_else(|| {
                std::thread::available_parallelism()
                    .map(|n| n.get().clamp(2, 8))
                    .unwrap_or(4)
            })
            .clamp(1, 32);
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .thread_name("olap-compute")
            .enable_all()
            .build()
            .expect("olap compute runtime")
    })
}

fn fnv64_bytes(b: &[u8]) -> u64 {
    let mut h = 0xcbf29ce484222325u64;
    for &byte in b {
        h ^= byte as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

fn decode_cached_context(context: &Bytes) -> DbResult<CachedCtx> {
    let cache = CTX_DECODE_CACHE.get_or_init(|| parking_lot::Mutex::new(std::collections::HashMap::new()));
    let h = fnv64_bytes(context);
    if let Some((raw, parsed)) = cache.lock().get(&h)
        && raw.as_ref() == context.as_ref()
    {
        return Ok(parsed.clone());
    }
    let (tenant, primary, secondary): (TenantContext, TableSchema, Option<TableSchema>) =
        serde_json::from_slice(context).map_err(crate::cor_err)?;
    let parsed: CachedCtx = Arc::new((tenant, Arc::new(primary), secondary.map(Arc::new)));
    let mut g = cache.lock();
    if g.len() >= 256 {
        g.clear();
    }
    g.insert(h, (context.clone(), parsed.clone()));
    Ok(parsed)
}

fn compile_cached_join_scan(
    tid: simpledb_common::TenantId,
    primary: &TableSchema,
    scan: &simpledb_sql::dist_cell::join::JoinScan,
) -> DbResult<Arc<simpledb_sql::dist_cell::join::CompiledJoinScan>> {
    let cache = JOIN_SCAN_CACHE.get_or_init(|| parking_lot::Mutex::new(std::collections::HashMap::new()));
    let key = (tid, primary.db_id, primary.table_id, primary.schema_version, scan.clone());
    if let Some(hit) = cache.lock().get(&key).cloned() {
        return Ok(hit);
    }
    let compiled = Arc::new(scan.compile(primary)?);
    let mut g = cache.lock();
    if g.len() >= 256 {
        g.clear();
    }
    g.insert(key, compiled.clone());
    Ok(compiled)
}

fn encode_compute_wire(resp: &DistRpcResp, table_id: u32, started: std::time::Instant) -> DbResult<Bytes> {
    let raw_bytes = bincode::serialize(resp).map_err(crate::cor_err)?;
    if raw_bytes.len() > 32 << 20 {
        return Err(cell_task::paged_join_refusal());
    }
    let wire = simpledb_storage::compress_rpc_lz4(&raw_bytes);
    tracing::debug!(
        target: "simpledb::native_scan", table_id,
        raw_bytes = raw_bytes.len(), wire_bytes = wire.len(),
        us = started.elapsed().as_micros() as u64, "cell task"
    );
    Ok(Bytes::from(wire))
}

pub const RPC_REQ_LZ4_MAGIC: [u8; 4] = *b"SLZ4";

static NEXT_OP_CACHE_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[inline]
pub fn next_op_cache_id() -> u64 {
    NEXT_OP_CACHE_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
}

/// Optionally wrap large compute RPC requests (`>= 4 KiB`) in an LZ4 frame prefixed with `SLZ4`.
/// Backward-compatible: `decode_compute_request` transparently accepts raw bincode frames too.
pub fn encode_compute_request(raw: &[u8]) -> Bytes {
    if raw.len() >= 4096 {
        let comp = simpledb_storage::compress_rpc_lz4(raw);
        if comp.len() + RPC_REQ_LZ4_MAGIC.len() < raw.len() {
            let mut out = Vec::with_capacity(RPC_REQ_LZ4_MAGIC.len() + comp.len());
            out.extend_from_slice(&RPC_REQ_LZ4_MAGIC);
            out.extend_from_slice(&comp);
            return Bytes::from(out);
        }
    }
    Bytes::copy_from_slice(raw)
}

type DecodedReqEntry = (
    u64,
    Bytes,
    Arc<tokio::sync::OnceCell<(Arc<DistReadOp>, u64)>>,
);
static BCAST_REQ_CACHE: std::sync::OnceLock<
    parking_lot::Mutex<std::collections::VecDeque<DecodedReqEntry>>,
> = std::sync::OnceLock::new();

fn decode_req_uncached(request: &Bytes) -> DbResult<DistReadOp> {
    if let Some(rest) = request.strip_prefix(&RPC_REQ_LZ4_MAGIC) {
        let dec = simpledb_storage::decompress_rpc_lz4(rest, 32 << 20)?;
        bincode_decode_rpc::<DistReadOp>(&dec)
    } else {
        bincode_decode_rpc::<DistReadOp>(request)
    }
}

async fn decode_cached_request(request: &Bytes) -> DbResult<(Arc<DistReadOp>, Option<u64>)> {
    if request.len() < 4096 {
        return Ok((Arc::new(decode_req_uncached(request)?), None));
    }
    let h = fnv64_bytes(request);
    let cache = BCAST_REQ_CACHE
        .get_or_init(|| parking_lot::Mutex::new(std::collections::VecDeque::new()));
    let cell = {
        let mut g = cache.lock();
        if let Some((_, _, existing)) = g
            .iter()
            .find(|(eh, eraw, _)| *eh == h && eraw.as_ref() == request.as_ref())
        {
            existing.clone()
        } else {
            let c = Arc::new(tokio::sync::OnceCell::new());
            if g.len() >= 16 {
                g.pop_front();
            }
            g.push_back((h, request.clone(), c.clone()));
            c
        }
    };
    let req_clone = request.clone();
    let (op, id) = cell
        .get_or_try_init(|| async move {
            let op = tokio::task::spawn_blocking(move || decode_req_uncached(&req_clone))
                .await
                .map_err(|e| crate::cor_err(format!("decode compute request join: {e}")))??;
            Ok::<_, DbError>((Arc::new(op), next_op_cache_id()))
        })
        .await?
        .clone();
    Ok((op, Some(id)))
}

#[allow(clippy::too_many_arguments)]
async fn run_olap_op(
    eng: Arc<dyn StorageEngine>,
    primary: Arc<TableSchema>,
    secondary: Option<Arc<TableSchema>>,
    tid: simpledb_common::TenantId,
    ts: u64,
    op: Arc<DistReadOp>,
    op_cache_id: Option<u64>,
    budget: CellBudget,
) -> DbResult<DistRpcResp> {
    if let DistReadOp::CellTask(_, None, ref spec) = *op
        && spec.is_lightweight_oltp()
    {
        let rows = cell_task::execute_cell_task_ref_cached(
            &eng,
            &primary,
            secondary.as_deref(),
            tid,
            ts,
            spec,
            budget,
            op_cache_id,
        )
        .await
        .map_err(|e| e.error)?;
        return Ok(DistRpcResp::CellTask(rows));
    }
    let _permit = olap_compute_semaphore()
        .acquire()
        .await
        .map_err(|_| crate::busy_err("compute executor unavailable"))?;
    let mode_flags = simpledb_sql::session::sql_mode_flags();
    match op.as_ref() {
        DistReadOp::PartialAgg(_, plan, _) => {
            let plan = plan.clone();
            let partial = olap_runtime()
                .spawn(simpledb_sql::session::scope_sql_mode_flags(mode_flags, async move {
                    partial_agg::execute_partial_agg_with_overlay_budgeted(
                        &eng, &primary, tid, &plan, ts, &Default::default(), budget,
                    )
                    .await
                }))
                .await
                .map_err(|e| crate::cor_err(format!("olap partial_agg join: {e}")))??;
            Ok(DistRpcResp::PartialAgg(partial))
        }
        DistReadOp::CellTask(_, _, _) => {
            let rows = olap_runtime()
                .spawn(simpledb_sql::session::scope_sql_mode_flags(mode_flags, async move {
                    let DistReadOp::CellTask(_, _, spec) = op.as_ref() else {
                        unreachable!()
                    };
                    cell_task::execute_cell_task_ref_cached(
                        &eng, &primary, secondary.as_deref(), tid, ts, spec, budget, op_cache_id,
                    )
                    .await
                    .map_err(|e| e.error)
                }))
                .await
                .map_err(|e| crate::cor_err(format!("olap cell_task join: {e}")))??;
            Ok(DistRpcResp::CellTask(rows))
        }
        DistReadOp::JoinPage(_, after, scan) => {
            let compiled = compile_cached_join_scan(tid, &primary, scan)?;
            let after = after.clone();
            let (rows, next) = olap_runtime()
                .spawn(simpledb_sql::session::scope_sql_mode_flags(mode_flags, async move {
                    compiled
                        .direct_page(eng.as_ref(), &primary, tid, ts, after.as_ref(), budget)
                        .await
                }))
                .await
                .map_err(|e| crate::cor_err(format!("olap join_page join: {e}")))??;
            Ok(DistRpcResp::RowPage(rows, next))
        }
    }
}

impl Cluster {
    /// Execute a validated native compute task (`PartialAgg`, `CellTask`, `JoinPage`) on the
    /// isolated OLAP runtime + shared `copr_cache`.
    /// Returns `Ok(Err(lz4_wire))` when served/cached through `copr_cache`, or `Ok(Ok(resp))`
    /// directly without extra bincode/LZ4 round-trips for non-cacheable local calls.
    #[allow(clippy::too_many_arguments)]
    pub async fn execute_native_compute(
        &self,
        eng: Arc<dyn StorageEngine>,
        ts: u64,
        tenant: &TenantContext,
        primary: Arc<TableSchema>,
        secondary: Option<Arc<TableSchema>>,
        op: Arc<DistReadOp>,
        op_cache_id: Option<u64>,
        deadline: Option<std::time::Instant>,
        req_bytes: Option<&Bytes>,
    ) -> DbResult<Result<DistRpcResp, Bytes>> {
        let mem = &self.data.queries;
        let mut budget = CellBudget::for_tenant_with_global(
            tenant,
            mem.counter_for(tenant.tenant_id),
            mem.global_budget(),
        );
        if let Some(dl) = deadline {
            budget = budget.with_deadline(dl);
        }
        let started = std::time::Instant::now();
        let cache_tag: Option<(u8, bool)> = match op.as_ref() {
            DistReadOp::PartialAgg(pt, plan, writes) => {
                if !writes.is_empty() {
                    return Err(DbError::Unsupported("invalid native read task".into()));
                }
                check(tenant, pt, &primary)?;
                Some((11, crate::internal_dist::partial_agg_is_copr_cacheable(plan)))
            }
            DistReadOp::CellTask(pt, st, spec) => {
                check(tenant, pt, &primary)?;
                match (st, secondary.as_ref()) {
                    (Some(target), Some(schema)) => check(tenant, target, schema)?,
                    (None, None) => {}
                    _ => return Err(DbError::WriterFenced),
                }
                (st.is_none() && secondary.is_none())
                    .then(|| (12, crate::internal_dist::cell_task_is_copr_cacheable(spec)))
            }
            DistReadOp::JoinPage(pt, _, _) if secondary.is_none() => {
                check(tenant, pt, &primary)?;
                None
            }
            _ => return Err(DbError::Unsupported("invalid native read task".into())),
        };
        let tid = tenant.tenant_id;
        if let (Some((op_tag, true)), Some(req)) = (cache_tag, req_bytes) {
            let table_id = primary.table_id;
            let eng_c = eng.clone();
            let primary_c = primary.clone();
            let wire = self
                .data
                .copr_cache
                .exec_cached_native(&eng, tid, &primary, ts, op_tag, true, req, move || async move {
                    let resp = run_olap_op(
                        eng_c,
                        primary_c,
                        secondary,
                        tid,
                        ts,
                        op,
                        op_cache_id,
                        budget,
                    )
                    .await?;
                    encode_compute_wire(&resp, table_id, started)
                })
                .await?;
            return Ok(Err(wire));
        }
        Ok(Ok(
            run_olap_op(eng, primary, secondary, tid, ts, op, op_cache_id, budget).await?,
        ))
    }

    pub(super) async fn compute(
        &self,
        view: DataView,
        a: &Access,
        context: &Bytes,
        request: &Bytes,
        deadline_ms: u64,
    ) -> DbResult<Bytes> {
        let ctx_arc = decode_cached_context(context)?;
        let (tenant, primary, secondary) = (&ctx_arc.0, ctx_arc.1.clone(), ctx_arc.2.clone());
        let ts = a.ts.min(view.limit());
        let eng: Arc<dyn StorageEngine> = Arc::new(view);
        let deadline = (deadline_ms > 0)
            .then(|| std::time::Instant::now() + std::time::Duration::from_millis(deadline_ms));
        let started = std::time::Instant::now();
        let table_id = primary.table_id;
        let (op, op_cache_id) = decode_cached_request(request).await?;
        match self
            .execute_native_compute(
                eng,
                ts,
                tenant,
                primary,
                secondary,
                op,
                op_cache_id,
                deadline,
                Some(request),
            )
            .await?
        {
            Ok(resp) => encode_compute_wire(&resp, table_id, started),
            Err(wire) => Ok(wire),
        }
    }
}
