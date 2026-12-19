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
static JOIN_SCAN_CACHE: std::sync::OnceLock<
    parking_lot::Mutex<
        std::collections::HashMap<(u32, u64, simpledb_sql::dist_cell::join::JoinScan), Arc<simpledb_sql::dist_cell::join::CompiledJoinScan>>,
    >,
> = std::sync::OnceLock::new();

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
    primary: &TableSchema,
    scan: &simpledb_sql::dist_cell::join::JoinScan,
) -> DbResult<Arc<simpledb_sql::dist_cell::join::CompiledJoinScan>> {
    let cache = JOIN_SCAN_CACHE.get_or_init(|| parking_lot::Mutex::new(std::collections::HashMap::new()));
    let key = (primary.table_id, primary.schema_version, scan.clone());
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

impl Cluster {
    pub async fn acquire_olap_permit(&self) -> DbResult<tokio::sync::SemaphorePermit<'static>> {
        olap_compute_semaphore()
            .acquire()
            .await
            .map_err(|_| crate::busy_err("compute executor unavailable"))
    }
    /// Run a heavy OLAP scan/compute future on the isolated `"olap-compute"` worker pool.
    pub async fn run_olap<F, T>(&self, fut: F) -> DbResult<T>
    where
        F: std::future::Future<Output = DbResult<T>> + Send + 'static,
        T: Send + 'static,
    {
        olap_runtime()
            .spawn(fut)
            .await
            .map_err(|e| crate::cor_err(format!("olap worker join error: {e}")))?
    }
    pub fn cell_budget(
        &self,
        tenant: &TenantContext,
        deadline: std::time::Instant,
    ) -> CellBudget {
        let mem = &self.data.queries;
        CellBudget::for_tenant_with_global(
            tenant,
            mem.counter_for(tenant.tenant_id),
            mem.global_budget(),
        )
        .with_deadline(deadline)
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
        let (tenant, primary, secondary) = (&ctx_arc.0, &ctx_arc.1, &ctx_arc.2);
        let ts = a.ts.min(view.limit());
        let eng: Arc<dyn StorageEngine> = Arc::new(view);
        let mem = &self.data.queries;
        let mut budget = CellBudget::for_tenant_with_global(
            tenant,
            mem.counter_for(tenant.tenant_id),
            mem.global_budget(),
        );
        if deadline_ms > 0 {
            budget = budget
                .with_deadline(std::time::Instant::now() + std::time::Duration::from_millis(deadline_ms));
        }
        let started = std::time::Instant::now();
        let op = bincode_decode_rpc::<DistReadOp>(request)?;
        if let DistReadOp::PartialAgg(pt, plan, writes) = op {
            if !writes.is_empty() {
                return Err(DbError::Unsupported("invalid native read task".into()));
            }
            check(tenant, &pt, primary)?;
            let cacheable = crate::internal_dist::partial_agg_is_copr_cacheable(&plan);
            let tid = tenant.tenant_id;
            let primary_c = primary.clone();
            let eng_c = eng.clone();
            return self
                .data
                .copr_cache
                .exec_cached_native(
                    &eng,
                    tid,
                    primary,
                    ts,
                    11,
                    cacheable,
                    request,
                    move || async move {
                        let _olap_permit = olap_compute_semaphore()
                            .acquire()
                            .await
                            .map_err(|_| crate::busy_err("compute executor unavailable"))?;
                        let table_id = primary_c.table_id;
                        let partial = olap_runtime()
                            .spawn(async move {
                                partial_agg::execute_partial_agg_with_overlay_budgeted(
                                    &eng_c,
                                    &primary_c,
                                    tid,
                                    &plan,
                                    ts,
                                    &Default::default(),
                                    budget,
                                )
                                .await
                            })
                            .await
                            .map_err(|e| crate::cor_err(format!("olap partial_agg join: {e}")))??;
                        let raw_bytes =
                            bincode::serialize(&DistRpcResp::PartialAgg(partial)).map_err(crate::cor_err)?;
                        if raw_bytes.len() > 32 << 20 {
                            return Err(cell_task::paged_join_refusal());
                        }
                        let wire = simpledb_storage::compress_rpc_lz4(&raw_bytes);
                        tracing::debug!(target:"simpledb::native_scan", table_id, raw_bytes=raw_bytes.len(), wire_bytes=wire.len(), us=started.elapsed().as_micros() as u64, "cell task");
                        Ok(Bytes::from(wire))
                    },
                )
                .await;
        }
        if let DistReadOp::CellTask(pt, None, spec) = op {
            if secondary.is_some() {
                return Err(DbError::WriterFenced);
            }
            check(tenant, &pt, primary)?;
            let cacheable = crate::internal_dist::cell_task_is_copr_cacheable(&spec);
            let tid = tenant.tenant_id;
            let primary_c = primary.clone();
            let eng_c = eng.clone();
            return self
                .data
                .copr_cache
                .exec_cached_native(
                    &eng,
                    tid,
                    primary,
                    ts,
                    12,
                    cacheable,
                    request,
                    move || async move {
                        let _olap_permit = olap_compute_semaphore()
                            .acquire()
                            .await
                            .map_err(|_| crate::busy_err("compute executor unavailable"))?;
                        let table_id = primary_c.table_id;
                        let rows = olap_runtime()
                            .spawn(async move {
                                cell_task::execute_cell_task(
                                    &eng_c,
                                    &primary_c,
                                    None,
                                    tid,
                                    ts,
                                    spec,
                                    budget,
                                )
                                .await
                                .map_err(|e| e.error)
                            })
                            .await
                            .map_err(|e| crate::cor_err(format!("olap cell_task join: {e}")))??;
                        let raw_bytes =
                            bincode::serialize(&DistRpcResp::CellTask(rows)).map_err(crate::cor_err)?;
                        if raw_bytes.len() > 32 << 20 {
                            return Err(cell_task::paged_join_refusal());
                        }
                        let wire = simpledb_storage::compress_rpc_lz4(&raw_bytes);
                        tracing::debug!(target:"simpledb::native_scan", table_id, raw_bytes=raw_bytes.len(), wire_bytes=wire.len(), us=started.elapsed().as_micros() as u64, "cell task");
                        Ok(Bytes::from(wire))
                    },
                )
                .await;
        }
        let _olap_permit = olap_compute_semaphore()
            .acquire()
            .await
            .map_err(|_| crate::busy_err("compute executor unavailable"))?;
        let tid = tenant.tenant_id;
        let out = match op {
            DistReadOp::CellTask(pt, st, spec) => {
                check(tenant, &pt, primary)?;
                match (st, secondary.as_ref()) {
                    (Some(target), Some(schema)) => check(tenant, &target, schema)?,
                    (None, None) => {}
                    _ => return Err(DbError::WriterFenced),
                }
                let primary_c = primary.clone();
                let secondary_c = secondary.clone();
                let eng_c = eng.clone();
                let rows = olap_runtime()
                    .spawn(async move {
                        cell_task::execute_cell_task(
                            &eng_c,
                            &primary_c,
                            secondary_c.as_deref(),
                            tid,
                            ts,
                            spec,
                            budget,
                        )
                        .await
                        .map_err(|e| e.error)
                    })
                    .await
                    .map_err(|e| crate::cor_err(format!("olap cell_task join: {e}")))??;
                DistRpcResp::CellTask(rows)
            }
            DistReadOp::JoinPage(pt, after, scan) if secondary.is_none() => {
                check(tenant, &pt, primary)?;
                let compiled = compile_cached_join_scan(primary, &scan)?;
                let primary_c = primary.clone();
                let eng_c = eng.clone();
                let (rows, next) = olap_runtime()
                    .spawn(async move {
                        compiled
                            .direct_page(
                                eng_c.as_ref(),
                                &primary_c,
                                tid,
                                ts,
                                after.as_ref(),
                                budget,
                            )
                            .await
                    })
                    .await
                    .map_err(|e| crate::cor_err(format!("olap join_page join: {e}")))??;
                DistRpcResp::RowPage(rows, next)
            }
            _ => return Err(DbError::Unsupported("invalid native read task".into())),
        };
        let raw_bytes = bincode::serialize(&out).map_err(crate::cor_err)?;
        if raw_bytes.len() > 32 << 20 {
            return Err(cell_task::paged_join_refusal());
        }
        let wire = simpledb_storage::compress_rpc_lz4(&raw_bytes);
        tracing::debug!(target:"simpledb::native_scan", table_id=primary.table_id, raw_bytes=raw_bytes.len(), wire_bytes=wire.len(), us=started.elapsed().as_micros() as u64, "cell task");
        Ok(wire.into())
    }
    /// Execute a local-home native compute task through the shared `copr_cache`
    /// so repeated BI queries on the local home shard get cache hits without re-scanning.
    #[allow(clippy::too_many_arguments)]
    pub async fn exec_cached_local_native<F, Fut>(
        &self,
        eng: &Arc<dyn StorageEngine>,
        tid: simpledb_common::TenantId,
        sch: &TableSchema,
        rts: u64,
        op_tag: u8,
        cacheable: bool,
        request_bytes: &Bytes,
        compute: F,
    ) -> DbResult<Bytes>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = DbResult<Bytes>>,
    {
        self.data
            .copr_cache
            .exec_cached_native(eng, tid, sch, rts, op_tag, cacheable, request_bytes, compute)
            .await
    }
}
