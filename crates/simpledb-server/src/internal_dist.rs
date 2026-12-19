//! Unified binary (`bincode`) distributed RPC endpoint (`POST /internal/dist/rpc`).
pub mod native;
use crate::protocol::{HDR_TENANT, extract_bearer_token, header_str, quote_ident};
use crate::server::{AppState, NodeRuntime};
use crate::{busy_err, conflict_err, cor_err, int_err, match_secret, next_key_after, sem_err, unauth_err, unsup_err};
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Router, routing::post};
use bincode::Options as _;
use serde::{Deserialize, Serialize};
use simpledb_catalog::{PartitionSpec, TableSchema, ddl::DdlEntry};
use simpledb_common::{ColumnMeta, Datum, DbError, DbResult, Durability, IsolationLevel, Lsn};
use simpledb_common::{NodeRole, Row, TableId, TenantContext, TenantId, TenantStatus, codec, now_unix_ms};
use simpledb_sql::{ExecutionOutput, PartialAggBatch, PartialAggPlan, QueryRequestOpts};
use simpledb_sql::{cell_task, dist_cell, dist_plan, expr, row_io};
use simpledb_storage::{MutationKind, PercolatorMutation, PercolatorStorage, PrewriteRequest};
use simpledb_storage::{SecondaryLockCheck, StorageEngine, TxnStatusResult, WriteOp};
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;

const DEFAULT_COPR_CACHE_BYTES: u64 = 32 << 20;
const MAX_COPR_ENTRY_BYTES: usize = 2 << 20;

#[derive(Debug, Clone, Copy, Default)]
pub struct CoprCacheSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub inserts: u64,
    pub coalesced: u64,
    pub weighted_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CoprCacheKey {
    op_tag: u8,
    tenant_id: TenantId,
    table_id: TableId,
    schema_version: u64,
    partition_epoch: u64,
    table_write_gen: u64,
    global_epoch: u64,
    payload: Bytes,
}

#[derive(Clone)]
struct CachedCoprEntry {
    wire_ok: Bytes,
    min_valid_read_ts: u64,
    dep_lsn: Lsn,
}

#[allow(clippy::large_enum_variant)]
pub(crate) enum DistRpcWire {
    Resp(wire::DistRpcResp),
    PreEncodedOk(Bytes),
}

#[allow(clippy::large_enum_variant)]
enum ReadOpOut {
    Resp(wire::DistRpcResp, Option<Lsn>),
    PreEncoded(Bytes, Option<Lsn>),
}

/// Bounded per-Cell coprocessor result cache (PartialAgg & deterministic read-only Select scans).
///
/// Keyed by `(tenant_id, physical_table_id, schema_version, partition_epoch, table_write_gen,
/// copr_global_epoch, exact_request_bytes)` with singleflight miss coalescing, pre-encoded wire
/// `Bytes` zero-copy hits, and strict Percolator Dekker barrier linearizability.
pub struct CellCoprCache {
    enabled: bool,
    cache: moka::sync::Cache<CoprCacheKey, CachedCoprEntry>,
    inflight: dashmap::DashMap<CoprCacheKey, Arc<tokio::sync::Notify>>,
    hits: AtomicU64,
    misses: AtomicU64,
    inserts: AtomicU64,
    coalesced: AtomicU64,
}

struct InflightGuard<'a> {
    map: &'a dashmap::DashMap<CoprCacheKey, Arc<tokio::sync::Notify>>,
    key: CoprCacheKey,
    notify: Arc<tokio::sync::Notify>,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.map.remove_if(&self.key, |_, v| Arc::ptr_eq(v, &self.notify));
        self.notify.notify_waiters();
    }
}

impl CellCoprCache {
    pub fn new(global_budget: Option<&simpledb_common::GlobalMemoryBudget>) -> Self {
        let cap = std::env::var("SIMPLEDB_COPR_CACHE_BYTES")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(if global_budget.is_some() { 16 << 20 } else { DEFAULT_COPR_CACHE_BYTES });
        let enabled = cap > 0;
        let cache = moka::sync::Cache::builder()
            .max_capacity(cap.max(1))
            .weigher(|k: &CoprCacheKey, v: &CachedCoprEntry| -> u32 {
                (k.payload.len().saturating_add(96).saturating_add(v.wire_ok.len()))
                    .min(u32::MAX as usize) as u32
            })
            .build();
        Self {
            enabled,
            cache,
            inflight: dashmap::DashMap::new(),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            inserts: AtomicU64::new(0),
            coalesced: AtomicU64::new(0),
        }
    }

    pub fn invalidate_all(&self) {
        self.cache.invalidate_all();
    }

    pub fn snapshot(&self) -> CoprCacheSnapshot {
        self.cache.run_pending_tasks();
        CoprCacheSnapshot {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            inserts: self.inserts.load(Ordering::Relaxed),
            coalesced: self.coalesced.load(Ordering::Relaxed),
            weighted_bytes: self.cache.weighted_size(),
        }
    }

    #[inline]
    fn dekker_probe(eng: &dyn StorageEngine, tid: TenantId, tbl: TableId, rts: u64) -> Option<(u64, u64, u64)> {
        // BUG-T1 (Dekker barrier): advance read_ts watermark + SeqCst fence STRICTLY BEFORE
        // checking active locks and table_write_state so concurrent 1PC/Async-Commit writers
        // cannot choose commit_ts <= rts after our check.
        if let Some(lt) = eng.lock_table() {
            lt.observe_ts(rts);
            std::sync::atomic::fence(Ordering::SeqCst);
            if lt.has_any_lock(tid, tbl) { return None; }
        }
        let st = eng.table_write_state(tid, tbl);
        (rts >= st.1).then_some(st)
    }

    #[inline]
    fn try_hit(&self, key: &CoprCacheKey, rts: u64) -> Option<ReadOpOut> {
        let entry = self.cache.get(key)?;
        if rts < entry.min_valid_read_ts { return None; }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(ReadOpOut::PreEncoded(entry.wire_ok.clone(), Some(entry.dep_lsn)))
    }

    /// Unified cache lookup + singleflight miss coalescing + pre-encoded wire `Bytes` caching.
    #[allow(clippy::too_many_arguments)]
    async fn exec_cached<K, F, Fut>(
        &self,
        eng: &Arc<dyn StorageEngine>,
        tid: TenantId,
        sch: &TableSchema,
        rts: u64,
        op_tag: u8,
        cacheable: bool,
        key_payload: &K,
        compute: F,
    ) -> DbResult<ReadOpOut>
    where
        K: Serialize,
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = DbResult<(wire::DistRpcResp, Option<Lsn>, bool)>>,
    {
        let mut cache_ctx = None;
        if self.enabled && cacheable
            && let Some((gen_b, _, ep_b)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
            && let Some(key) = build_copr_key(op_tag, tid, sch, gen_b, ep_b, key_payload)
        {
            if let Some(hit) = self.try_hit(&key, rts) { return Ok(hit); }
            if let Some(wait_n) = self.inflight.get(&key).map(|v| v.value().clone()) {
                let fut = wait_n.notified();
                tokio::pin!(fut);
                fut.as_mut().enable();
                // BUG-T10a: compare Notify Arc identity to prevent ABA 5-second hang.
                if self.inflight.get(&key).is_some_and(|v| Arc::ptr_eq(v.value(), &wait_n)) {
                    let _ = tokio::time::timeout(Duration::from_secs(5), fut).await;
                }
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                if let Some((gen_c, _, ep_c)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
                    && gen_c == gen_b && ep_c == ep_b
                    && let Some(hit) = self.try_hit(&key, rts)
                {
                    return Ok(hit);
                }
            }
            self.misses.fetch_add(1, Ordering::Relaxed);
            let notify = Arc::new(tokio::sync::Notify::new());
            let guard = match self.inflight.entry(key.clone()) {
                dashmap::mapref::entry::Entry::Vacant(v) => {
                    v.insert(notify.clone());
                    Some(InflightGuard { map: &self.inflight, key: key.clone(), notify })
                }
                dashmap::mapref::entry::Entry::Occupied(_) => None,
            };
            cache_ctx = Some((key, gen_b, ep_b, guard));
        }
        let (resp, dep, allow_cache) = compute().await?;
        if allow_cache && let Some((key, gen_b, ep_b, _guard)) = cache_ctx
            && let Some((gen_a, _, ep_a)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
            && gen_a == gen_b && ep_a == ep_b
            && let Ok(wire_ok) = bincode_encode_ok_resp(&resp)
            && wire_ok.len() <= MAX_COPR_ENTRY_BYTES
        {
            let dep_lsn = eng.visible_lsn();
            self.cache.insert(key, CachedCoprEntry { wire_ok: wire_ok.clone(), min_valid_read_ts: rts, dep_lsn });
            self.inserts.fetch_add(1, Ordering::Relaxed);
            return Ok(ReadOpOut::PreEncoded(wire_ok, dep));
        }
        Ok(ReadOpOut::Resp(resp, dep))
    }

    /// Native-mode coprocessor cache lookup + singleflight coalescing keyed directly on the
    /// already-serialized `request: &Bytes` (zero re-serialization!) and caching the final
    /// LZ4-compressed wire `Bytes`. Relies on `LsmCore`'s unique per-instance `copr_global_epoch`
    /// and strict Dekker barrier (`dekker_probe`) to prevent cross-shard or stale hits.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn exec_cached_native<F, Fut>(
        &self,
        eng: &Arc<dyn StorageEngine>,
        tid: TenantId,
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
        let mut cache_ctx = None;
        if self.enabled
            && cacheable
            && request_bytes.len() <= (64 << 10)
            && let Some((gen_b, _, ep_b)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
        {
            let key = CoprCacheKey {
                op_tag,
                tenant_id: tid,
                table_id: sch.table_id,
                schema_version: sch.schema_version,
                partition_epoch: sch.partition.as_ref().map_or(0, |p| p.epoch),
                table_write_gen: gen_b,
                global_epoch: ep_b,
                payload: request_bytes.clone(),
            };
            if let Some(entry) = self.cache.get(&key)
                && rts >= entry.min_valid_read_ts
            {
                self.hits.fetch_add(1, Ordering::Relaxed);
                return Ok(entry.wire_ok);
            }
            if let Some(wait_n) = self.inflight.get(&key).map(|v| v.value().clone()) {
                let fut = wait_n.notified();
                tokio::pin!(fut);
                fut.as_mut().enable();
                if self.inflight.get(&key).is_some_and(|v| Arc::ptr_eq(v.value(), &wait_n)) {
                    let _ = tokio::time::timeout(Duration::from_secs(5), fut).await;
                }
                self.coalesced.fetch_add(1, Ordering::Relaxed);
                if let Some((gen_c, _, ep_c)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
                    && gen_c == gen_b
                    && ep_c == ep_b
                    && let Some(entry) = self.cache.get(&key)
                    && rts >= entry.min_valid_read_ts
                {
                    self.hits.fetch_add(1, Ordering::Relaxed);
                    return Ok(entry.wire_ok);
                }
            }
            self.misses.fetch_add(1, Ordering::Relaxed);
            let notify = Arc::new(tokio::sync::Notify::new());
            let guard = match self.inflight.entry(key.clone()) {
                dashmap::mapref::entry::Entry::Vacant(v) => {
                    v.insert(notify.clone());
                    Some(InflightGuard { map: &self.inflight, key: key.clone(), notify })
                }
                dashmap::mapref::entry::Entry::Occupied(_) => None,
            };
            cache_ctx = Some((key, gen_b, ep_b, guard));
        }
        let wire = compute().await?;
        if wire.len() <= MAX_COPR_ENTRY_BYTES
            && let Some((key, gen_b, ep_b, _guard)) = cache_ctx
            && let Some((gen_a, _, ep_a)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
            && gen_a == gen_b
            && ep_a == ep_b
        {
            self.cache.insert(
                key,
                CachedCoprEntry {
                    wire_ok: wire.clone(),
                    min_valid_read_ts: rts,
                    dep_lsn: eng.visible_lsn(),
                },
            );
            self.inserts.fetch_add(1, Ordering::Relaxed);
        }
        Ok(wire)
    }
}

/// Zero-allocation ASCII SQL token scanner rejecting locking reads, session variables (`@@`),
/// and non-deterministic / side-effecting SQL functions regardless of whitespace before `(`.
fn sql_is_copr_cacheable(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let (mut i, n) = (0usize, bytes.len());
    let (mut prev1, mut prev2): (&[u8], &[u8]) = (b"", b"");
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    while i < n {
        match bytes[i] {
            b'\'' => {
                i += 1;
                while i < n {
                    if bytes[i] == b'\\' { i = (i + 2).min(n); continue; }
                    if bytes[i] == b'\'' {
                        i += 1;
                        if i < n && bytes[i] == b'\'' { i += 1; continue; }
                        break;
                    }
                    i += 1;
                }
                (prev2, prev1) = (prev1, b"");
            }
            b'@' if i + 1 < n && bytes[i + 1] == b'@' => return false,
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < n && is_id(bytes[i]) { i += 1; }
                let tok = &bytes[start..i];
                let mut j = i;
                while j < n && bytes[j].is_ascii_whitespace() { j += 1; }
                let is_call = j < n && bytes[j] == b'(';
                if (prev1.eq_ignore_ascii_case(b"FOR") && (tok.eq_ignore_ascii_case(b"UPDATE") || tok.eq_ignore_ascii_case(b"SHARE")))
                    || (prev2.eq_ignore_ascii_case(b"LOCK") && prev1.eq_ignore_ascii_case(b"IN") && tok.eq_ignore_ascii_case(b"SHARE"))
                {
                    return false;
                }
                const VOLATILE_BARE: &[&[u8]] = &[
                    b"CURRENT_TIMESTAMP", b"CURRENT_DATE", b"CURRENT_TIME",
                    b"LOCALTIME", b"LOCALTIMESTAMP", b"UTC_TIMESTAMP", b"UTC_DATE", b"UTC_TIME",
                    b"CURRENT_USER", b"SESSION_USER", b"SYSTEM_USER", b"CURDATE", b"CURTIME",
                ];
                if VOLATILE_BARE.iter().any(|k| tok.eq_ignore_ascii_case(k)) { return false; }
                if is_call {
                    const VOLATILE_FNS: &[&[u8]] = &[
                        b"NOW", b"SYSDATE", b"UNIX_TIMESTAMP", b"RAND", b"RANDOM",
                        b"UUID", b"UUID_SHORT", b"SLEEP", b"CONNECTION_ID",
                        b"LAST_INSERT_ID", b"FOUND_ROWS", b"ROW_COUNT", b"VERSION",
                        b"DATABASE", b"SCHEMA", b"USER", b"BENCHMARK",
                        b"GET_LOCK", b"RELEASE_LOCK", b"IS_FREE_LOCK", b"IS_USED_LOCK", b"RELEASE_ALL_LOCKS",
                    ];
                    if VOLATILE_FNS.iter().any(|k| tok.eq_ignore_ascii_case(k)) { return false; }
                }
                (prev2, prev1) = (prev1, tok);
            }
            b if b.is_ascii_whitespace() => { i += 1; }
            _ => { i += 1; (prev2, prev1) = (prev1, b""); }
        }
    }
    true
}

pub fn partial_agg_is_copr_cacheable_pub(plan: &PartialAggPlan) -> bool {
    partial_agg_is_copr_cacheable(plan)
}

pub(crate) fn partial_agg_is_copr_cacheable(plan: &PartialAggPlan) -> bool {
    if let Some(w) = &plan.where_sql && !sql_is_copr_cacheable(w) { return false; }
    if let Some(h) = &plan.having_sql && !sql_is_copr_cacheable(h) { return false; }
    if plan.group_by_sql.iter().any(|g| !sql_is_copr_cacheable(g)) { return false; }
    plan.agg_items.iter().all(|it| it.op.expr_sql().is_none_or(sql_is_copr_cacheable))
}

pub fn cell_task_is_copr_cacheable(spec: &simpledb_sql::cell_task::CellTaskSpec) -> bool {
    use simpledb_sql::cell_task::CellStage;
    if spec.scan.filters.iter().any(|f| !sql_is_copr_cacheable(f)) {
        return false;
    }
    let fused_ok = |f: &simpledb_sql::cell_task::FusedAggSpec| {
        f.where_sql.as_deref().is_none_or(sql_is_copr_cacheable)
            && f.group_by_sql.iter().all(|g| sql_is_copr_cacheable(g))
            && f.agg_items.iter().all(|it| it.op.expr_sql().is_none_or(sql_is_copr_cacheable))
    };
    !spec.stages.iter().any(|st| match st {
        CellStage::BroadcastHashJoin {
            equi_pairs_sql,
            inequalities_sql,
            residual_on_sql,
            ..
        } => {
            equi_pairs_sql.iter().any(|(a, b)| !sql_is_copr_cacheable(a) || !sql_is_copr_cacheable(b))
                || inequalities_sql.iter().any(|(a, b)| !sql_is_copr_cacheable(a) || !sql_is_copr_cacheable(b))
                || residual_on_sql.as_deref().is_some_and(|s| !sql_is_copr_cacheable(s))
        }
        CellStage::ColocatedJoin { .. } => true,
        CellStage::StreamingGroupAgg { agg, having_post_sql, .. } => {
            !fused_ok(agg) || having_post_sql.as_deref().is_some_and(|s| !sql_is_copr_cacheable(s))
        }
        CellStage::FusedPartialAgg(agg) => !fused_ok(agg),
        CellStage::TopN { .. } => false,
        CellStage::PeerGroups { predicate_sql, .. } => !sql_is_copr_cacheable(predicate_sql),
    })
}

fn bincode_encode_ok_resp(resp: &wire::DistRpcResp) -> DbResult<Bytes> {
    let ok: Result<&wire::DistRpcResp, &DbError> = Ok(resp);
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_DIST_RPC_BYTES)
        .serialize(&ok).map(Bytes::from).map_err(|e| DbError::Internal(format!("bincode: {e}")))
}

fn build_copr_key<T: Serialize>(
    op_tag: u8, tid: TenantId, sch: &TableSchema, wgen: u64, global_epoch: u64, payload_val: &T,
) -> Option<CoprCacheKey> {
    let raw = bincode::serialize(payload_val).ok()?;
    if raw.len() > 64 << 10 { return None; }
    let part_ep = sch.partition.as_ref().map_or(0, |p| p.epoch);
    Some(CoprCacheKey {
        op_tag,
        tenant_id: tid,
        table_id: sch.table_id,
        schema_version: sch.schema_version,
        partition_epoch: part_ep,
        table_write_gen: wgen,
        global_epoch,
        payload: Bytes::from(raw),
    })
}

pub const INTERNAL_HDR_TOKEN: &str = "x-db-internal-token";
pub const INTERNAL_DIST_RPC_PATH: &str = "/internal/dist/rpc";
pub const MAX_DIST_RPC_BYTES: u64 = 64 * 1024 * 1024;

pub fn bincode_decode_rpc<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(MAX_DIST_RPC_BYTES)
        .deserialize(raw).map_err(|e| DbError::SyntaxError(format!("bincode: {e}")))
}

/// Internal Router <-> Cell RPC wire types (`WIRE_PROTOCOL_VERSION = "2"`).
///
/// # Wire Evolution Contract
/// These types are serialized with fixed-int `bincode` inside gRPC `DistRpcFrame.payload`
/// (with HTTP `/internal/dist/rpc` fallback). To keep rolling upgrades safe:
/// 1. NEVER reorder, rename-by-position, or remove existing enum variants.
/// 2. Always append new enum variants at the END of `DistRpcReq`, `DistRpcResp`,
///    `DistReadOp`, and `DistWriteOp`.
/// 3. Any breaking layout change MUST bump `simpledb_proto::WIRE_PROTOCOL_VERSION` and
///    update `wire_compat_tests` below.
pub mod wire {
    use super::*;
    dto! {
        pub struct PendingLock { pub tenant_id: TenantId, pub table_id: TableId, pub start_ts: u64, pub primary_key: Bytes, pub primary_partition: u32, #[serde(default)] pub tenant_slug: String }
        pub struct TableTarget { pub tenant: String, pub db: String, pub table: String, pub stamp: Option<(TableId, u64, u64)> }
        pub struct ExecPrewriteReq { pub target: TableTarget, pub expected_epoch: u64, pub start_ts: u64, pub primary_key: Bytes, pub primary_partition: u32, pub ttl_ms: u32, pub use_async_commit: bool, pub secondaries: Vec<(u32, Bytes)>, pub min_commit_ts: u64, pub is_1pc: bool, pub op: DistWriteOp }
    }
    impl TableTarget {
        fns! {
            pub fn is_decision(&self) -> bool { self.db.is_empty() && self.table.is_empty() }
            pub fn new(t: impl Into<String>, d: impl Into<String>, tbl: impl Into<String>) -> Self { Self { tenant: t.into(), db: d.into(), table: tbl.into(), stamp: None } }
        }
    }
    macro_rules! wire_enums { ($($vis:vis enum $n:ident { $($body:tt)* })*) => { $(#[derive(Debug, Clone, Serialize, Deserialize)] #[allow(clippy::type_complexity)] $vis enum $n { $($body)* })* }; }
    wire_enums! {
        pub enum DistWriteOp {
            SqlStatements(Vec<(String, Vec<Datum>)>),
            InsertRows { rows: Vec<Row>, ignore: bool },
            RawMutations(Vec<PercolatorMutation>),
            RawMutationsAt(Vec<(PercolatorMutation, u64)>),
            UpsertRows {
                rows: Vec<Row>,
                replace_into: bool,
                on_dup_sql: Option<String>,
                row_alias: Option<String>,
                col_aliases: Option<Vec<String>>,
            },
        }
        pub enum DistReadOp {
            PartialAgg(TableTarget, PartialAggPlan, Vec<PercolatorMutation>), Select(TableTarget, String, Vec<Datum>, #[serde(default)] Vec<PercolatorMutation>),
            ColocatedJoin(TableTarget, TableTarget, String, Vec<Datum>), ScanAllRows(TableTarget), ScanUnpartTable(String),
            IndexOwners(TableTarget, Bytes, usize, bool), SelectKeys(TableTarget, String, Vec<Datum>, Vec<Bytes>),
            ScanPage(TableTarget, Option<Bytes>, Option<Vec<bool>>), PartitionWeights(TableTarget, Option<Bytes>),
            JoinPage(TableTarget, Option<Bytes>, dist_cell::join::JoinScan),
            CellTask(TableTarget, Option<TableTarget>, cell_task::CellTaskSpec),
        }
        pub enum DistRpcReq {
            AuthenticateTenant(String, Option<String>), DraftTable(TableTarget, String, TableId, PartitionSpec, Option<String>),
            ApplyDdl(u64, Vec<(DdlEntry, Option<TableSchema>)>, bool), SafeTs(u64, u64, Lsn),
            Stage(TableTarget, u64, DistWriteOp, Vec<PercolatorMutation>), ExecPrewrite(ExecPrewriteReq),
            Commit2pc(TableTarget, u64, u64, Vec<Bytes>, bool), Rollback2pc(TableTarget, u64, Vec<Bytes>),
            CheckTxnStatus(TableTarget, Bytes, u64, u64, bool), CheckSecondaries(TableTarget, u64, Vec<Bytes>),
            ResolveLock(TableTarget, u64, u64, Vec<Bytes>), PartialRead(String, String, u64, u64, DistReadOp),
            Control(crate::dist_control::Control), Replay(String, Bytes, u64), InspectLocks,
            LocalBatch(u64, u64, Vec<(TableTarget, u32, Vec<PercolatorMutation>)>), InspectTables(Vec<(String, TableId)>),
            LoadGeneration(u64, String, TableSchema, String, u64, Vec<Row>), RestoreCheck(String, Vec<(String, String)>),
            LocalBatchAt(u64, u64, Vec<(TableTarget, u32, Vec<(PercolatorMutation, u64)>)>), HistoryPage(TableTarget, u64, u64, Option<Bytes>),
            CopyGenerationPage { job: u64, source: TableTarget, dest: TableSchema, cell: String, snapshot: u64, after: Option<Bytes>, start_ts: u64 },
            AcquirePessimisticLock { target: TableTarget, start_ts: u64, for_update_ts: u64, primary_key: Bytes, primary_partition: u32, ttl_ms: u32, wait_timeout_ms: u64, keys: Vec<Bytes> },
            ReleasePessimisticLock(TableTarget, u64, Vec<Bytes>),
            ExportSplitSnapshot { split_id: String, source_cell: String, target: TableTarget, clip_start: Option<Bytes>, clip_end: Option<Bytes> },
            InstallSplitSnapshot(simpledb_storage::SplitSnapshotDescriptor),
            ExportSplitDelta { split_id: String, target: TableTarget, after_lsn: Lsn, clip_start: Option<Bytes>, clip_end: Option<Bytes> },
            ApplySplitDelta(simpledb_storage::SplitDeltaBatch),
            TrimSplitSource { target: TableTarget, clip_start: Option<Bytes>, clip_end: Option<Bytes> }, TableStats(TableTarget, u64),
        }
        pub enum DistRpcResp {
            Ok(Lsn, Lsn), Authenticated(TenantContext), Created(TenantId, u32, TableSchema),
            Staged(Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>),
            Prewritten(u64, Option<u64>, Vec<u64>, Vec<Bytes>), TxnStatus(TxnStatusResult),
            SecondaryCheck(SecondaryLockCheck), Resolved(usize), PartialAgg(PartialAggBatch),
            Rows(Vec<ColumnMeta>, Vec<Row>), Bound(String), Tables(Vec<simpledb_catalog::GlobalTableMeta>),
            Replay(Option<(u64, Bytes)>), Locks(Option<u64>, Vec<PendingLock>),
            Registered(u64, u64, bool), PendingDdl(Option<simpledb_catalog::ddl::DdlJob>), UnpartTable(TableSchema, Vec<ColumnMeta>, Vec<Row>),
            RowPage(Vec<Row>, Option<Bytes>), PartitionWeights(Vec<(u32, u64)>, Option<Bytes>),
            HistoryPage(Vec<simpledb_storage::RowVersion>, Option<Bytes>), ReplayBinding(String, bool),
            CopiedPage { high: u64, moved: Vec<Row>, next: Option<Bytes>, weights: Vec<(u32, u64)> }, PessimisticLocked(Vec<Bytes>),
            SplitSnapshot(simpledb_storage::SplitSnapshotDescriptor), SplitDelta(simpledb_storage::SplitDeltaBatch),
            TableStats { approx_bytes: u64, approx_entries: u64, sample_midpoint: Option<Datum> }, InputLocked(usize, DbError),
            CellTask(cell_task::CellTaskOutput),
        }
    }
}
use wire::*;

fn input_result<T>(result: Result<T, simpledb_common::error::InputError>, success: impl FnOnce(T) -> DistRpcResp) -> DbResult<DistRpcResp> {
    match result {
        Ok(value) => Ok(success(value)),
        Err(simpledb_common::error::InputError { input: Some(index), error: e @ DbError::KeyLocked {.. } }) => Ok(DistRpcResp::InputLocked(index, e)),
        Err(e) => Err(e.error),
    }
}
pub(crate) async fn scan_row_page(
    eng: &Arc<dyn StorageEngine>, schema: &TableSchema, tid: TenantId, rts: u64,
    after: Option<Bytes>, needed: Option<&[bool]>, weights: Option<&mut HashMap<u32, u64>>,
) -> DbResult<(Vec<Row>, Option<Bytes>)> {
    scan_row_page_bounded(eng, schema, tid, rts, after, None, needed, weights, None).await
}
#[allow(clippy::too_many_arguments)]
pub(crate) async fn scan_row_page_bounded(
    eng: &Arc<dyn StorageEngine>, schema: &TableSchema, tid: TenantId, rts: u64,
    after: Option<Bytes>, pk_range: Option<(&Bytes, &Bytes)>, needed: Option<&[bool]>, mut weights: Option<&mut HashMap<u32, u64>>,
    projection: Option<&dist_cell::join::CompiledJoinScan>,
) -> DbResult<(Vec<Row>, Option<Bytes>)> {
    const PAGE_BYTES: u64 = 2 << 20;
    const PROJ_CHUNK_BYTES: u64 = 512 * 1024;
    // Stage 1: Keep the MVCC cursor open across larger batches (131k filtered rows / 512 KiB)
    // to eliminate per-128KiB LSM iterator teardown while still yielding for fence/cancel checks.
    let max_rows = if projection.is_some() { 131_072 } else { 4_096 };
    let mut scanned = 0usize;
    let table = schema.table_id; let prefix = codec::encode_mvcc_write_subtag_prefix(tid, table, codec::MVCC_SUBTAG_ROW);
    let mut end = codec::prefix_end(&prefix).ok_or_else(|| cor_err("invalid row prefix"))?;
    let mut start = if let Some(key) = after {
        bail_if!(key.first() != Some(&codec::MVCC_SUBTAG_ROW), sem_err("invalid row cursor"));
        codec::prefix_end(&codec::encode_mvcc_write_key_prefix(tid, table, &key)).ok_or_else(|| sem_err("invalid row cursor"))?
    } else { prefix };
    if let Some((lo_lk, hi_lk)) = pk_range {
        if lo_lk >= hi_lk { return Ok((Vec::new(), None)); }
        let wk_lo = codec::encode_mvcc_write_key_prefix(tid, table, lo_lk);
        let wk_hi = codec::encode_mvcc_write_key_prefix(tid, table, hi_lk);
        if wk_lo > start { start = wk_lo; }
        if wk_hi < end { end = wk_hi; }
    }
    if start >= end { return Ok((Vec::new(), None)); }
    let mut rows = Vec::with_capacity(if projection.is_some() { 256 } else { 512 }); let mut size = 0u64; let mut last = Vec::new();
    let mut more = false; PercolatorStorage::new(eng.clone()).mvcc_visit_puts(tid, table, &start, &end, rts, |key, raw| {
            if let Some(scan) = projection {
                scanned += 1;
                // Stage 2: Zero-decode raw-bytes prefilter before decoding any Datum/String!
                if !scan.eval_raw(raw)? {
                    more = scanned >= max_rows;
                    if more { last.extend_from_slice(key); }
                    return Ok(!more);
                }
                let mut row = dist_cell::decode_row_inline_pruned(schema, raw, needed)?;
                // A rejected row still advances the cursor, including a fully filtered page.
                let keep = scan.project(&mut row)?;
                if keep {
                    size += simpledb_sql::qos::approx_row_bytes(&row);
                    rows.push(row);
                }
                more = scanned >= max_rows || size >= PROJ_CHUNK_BYTES;
                if more { last.extend_from_slice(key); }
                return Ok(!more);
            }
            let row = dist_cell::decode_row_inline_pruned(schema, raw, needed)?;
            scanned += 1;
            size = size.saturating_add(simpledb_sql::qos::approx_row_bytes(&row));
            if !rows.is_empty() && size > PAGE_BYTES { more = true; return Ok(false); }
            if let Some(totals) = weights.as_deref_mut() {
                let spec = schema.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
                let pid = dist_plan::route_row(schema, spec, &row)?; *totals.entry(pid).or_default() += raw.len() as u64;
            }
            rows.push(row); last.clear(); last.extend_from_slice(key); more = rows.len() == max_rows; Ok(!more)
        }).await?;
    Ok((rows, more.then(|| Bytes::from(last))))
}
pub(crate) async fn load_generation_rows(
    rt: &NodeRuntime, ten: &TenantContext, mut schema: TableSchema, cell: &str, start: u64, rows: Vec<Row>, forward: bool,
) -> DbResult<(u64, u64, Vec<Row>)> {
    let _wg = write_gate(rt, ten, true).await?; let spec = schema.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
    spec.validate_against_schema(&schema)?; let (mut local, mut moved) = (Vec::with_capacity(rows.len()), Vec::new()); for row in rows {
        bail_if!(row.len() != schema.columns.len(), cor_err("wrong column count")); let pid = dist_plan::route_row(&schema, spec, &row)?;
        let owner = spec.placement_for(pid).ok_or_else(|| cor_err("unplaced partition"))?;
        if owner.cell_id == cell { local.push(row); } else if forward { moved.push(row); } else { return Err(cor_err("invalid row placement")); }
    }
    if local.is_empty() { return Ok((start, 0, moved)); }
    schema.table_id = spec.physical_id(schema.table_id); let store = rt.sql.storage();
    let (n, muts) = dist_cell::cell_stage_insert_rows_with_overlay(store, &schema, ten.tenant_id, &local, false, start, &mut HashMap::new()).await?;
    bail_if!(n != local.len() as u64, cor_err("generation row count mismatch")); check_dist_quota(rt, ten, &muts)?;
    let ts = PercolatorStorage::new(store.clone()).commit_1pc(ten.tenant_id, schema.table_id, start, muts).await?; Ok((ts, n, moved))
}
fns! {
    fn rows_resp(o: ExecutionOutput) -> DistRpcResp { DistRpcResp::Rows(o.columns, o.rows) }
    fn valid_decision_muts(m: &[PercolatorMutation]) -> bool { m.len() == 1 && m[0].logical_key.len() == 33 && m[0].logical_key[0] == 3 }
    fn overlay_map(muts: &[PercolatorMutation]) -> HashMap<Bytes, Option<Bytes>> {
        muts.iter().filter_map(|m| match &m.kind { MutationKind::Put(v) => Some((m.logical_key.clone(), Some(v.clone()))), MutationKind::Delete => Some((m.logical_key.clone(), None)), MutationKind::LockOnly => None }).collect()
    }
    fn col_meta(name: String, data_type: String) -> ColumnMeta { ColumnMeta { name, data_type } }
    fn unpart_opts(database: String) -> QueryRequestOpts { QueryRequestOpts { database, ..Default::default() } }
    fn stale_ep_err(table_id: TableId, expected_epoch: u64, actual_epoch: u64) -> DbError { DbError::StalePartitionEpoch { table_id, expected_epoch, actual_epoch } }
    fn mk_pending_lock(tenant_id: TenantId, tenant_slug: String, table_id: TableId, start_ts: u64, primary_key: Bytes, primary_partition: u32) -> PendingLock { PendingLock { tenant_id, table_id, start_ts, primary_key, primary_partition, tenant_slug } }
    fn mk_pw_req(tenant_id: TenantId, table_id: TableId, r: ExecPrewriteReq, mutations: Vec<PercolatorMutation>) -> PrewriteRequest {
        PrewriteRequest { tenant_id, table_id, start_ts: r.start_ts, primary_key: r.primary_key, primary_partition: r.primary_partition, ttl_ms: r.ttl_ms, use_async_commit: r.use_async_commit, secondaries: r.secondaries, min_commit_ts: r.min_commit_ts, mutations }
    }
    pub(crate) fn chk_gc_sp(st: &dyn StorageEngine, ts: u64) -> DbResult<()> { bail_if!(ts > 0 && ts <= st.global_gc_safepoint(), DbError::TransactionAborted("snapshot expired on Cell".into())); Ok(()) }
    fn check_dist_quota(rt: &NodeRuntime, ten: &TenantContext, muts: &[PercolatorMutation]) -> DbResult<()> {
        let max_b = ten.quota.max_storage_bytes;
        bail_if!(muts.iter().any(|m| matches!(m.kind, MutationKind::Put(_))) && rt.sql.tenants().approx_storage_bytes(ten.tenant_id) >= max_b, DbError::StorageQuotaExceeded(format!("tenant '{}' exceeded storage quota {max_b}", ten.tenant_slug))); Ok(())
    }
    pub fn build_internal_dist_routes(state: Arc<AppState>) -> Router {
        Router::new().route(INTERNAL_DIST_RPC_PATH, post(handle_dist_rpc)).with_state(state)
    }
}
afns! {
    pub(crate) async fn resolve_tenant(rt: &NodeRuntime, slug: &str) -> DbResult<TenantContext> {
        match rt.sql.tenants().authenticate(slug, None, false).await {
            Ok(ctx) => Ok(ctx), Err(DbError::TenantNotFound(_))
                if slug.eq_ignore_ascii_case(simpledb_common::DEFAULT_TENANT_SLUG) => { Ok(TenantContext::default_tenant()) }
            Err(e) => Err(e),
        }
    }
    pub(crate) async fn resolve_tbl(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, Arc<TableSchema>)> {
        let ten = resolve_tenant(rt, &t.tenant).await?;
        let sch = rt.sql.catalog().get_table_arc_at(ten.tenant_id, &t.db, &t.table, None, None).await?.ok_or_else(|| DbError::TableNotFound(t.table.clone()))?;
        let actual_ep = sch.partition.as_ref().map_or(0, |p| p.epoch); if let Some((id, ver, ep)) = t.stamp {
            bail_if!(id != sch.table_id, conflict_err("distributed schema changed")); bail_if!(ep != actual_ep, stale_ep_err(id, ep, actual_ep));
            bail_if!(ver != sch.schema_version, conflict_err("distributed schema changed"));
        }
        // D1: Per-NodeRuntime physical TableSchema cache verified by `Arc::ptr_eq` on the logical schema
        // so every Cell RPC is an O(1) Arc::clone with zero cross-instance or schema-mutation collisions.
        let sch = if let Some(p) = &sch.partition && p.storage_id != 0 {
            let k = (ten.tenant_id, sch.db_id, sch.table_id, sch.schema_version, actual_ep, p.storage_id);
            if let Some(hit) = rt.phys_schema_cache.get(&k) && Arc::ptr_eq(&hit.0, &sch) { hit.1.clone() } else {
                let mut cloned = (*sch).clone(); cloned.table_id = p.storage_id; let arc = Arc::new(cloned);
                if rt.phys_schema_cache.len() >= 4096 { rt.phys_schema_cache.clear(); }
                rt.phys_schema_cache.insert(k, (sch.clone(), arc.clone())); arc
            }
        } else { sch }; Ok((ten, sch))
    }
    async fn resolve_id(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, TableId)> {
        if t.is_decision() {
            let (phys_tbl, tid_hint) = t.stamp.map_or((0, 0), |(tbl, tid, _)| (tbl, tid));
            let res = if t.tenant.is_empty() { Err(DbError::TenantNotFound(String::new())) } else { resolve_tenant(rt, &t.tenant).await };
            let ten = match res {
                Ok(ten) => ten,
                Err(DbError::TenantNotFound(_)) if tid_hint > 0 => TenantContext { tenant_id: tid_hint, tenant_slug: t.tenant.clone(), ..TenantContext::default_tenant() },
                Err(e) => return Err(e),
            }; return Ok((ten, phys_tbl));
        }
        resolve_tbl(rt, t).await.map(|(ten, sch)| (ten, sch.table_id))
    }
    async fn check_tenant_writable(rt: &NodeRuntime, ten: &TenantContext, block_migrating: bool) -> DbResult<()> {
        if let Some(m) = rt.sql.tenants().get_tenant_arc(&ten.tenant_slug).await? {
            if m.status == TenantStatus::MigratingReadOnly {
                bail_if!(block_migrating, DbError::ReadOnly);
            } else if m.status != TenantStatus::Active {
                return Err(DbError::TenantSuspended(ten.tenant_slug.clone()));
            }
        }
        Ok(())
    }
    async fn write_gate(rt: &NodeRuntime, ten: &TenantContext, block_migrating: bool) -> DbResult<tokio::sync::OwnedRwLockReadGuard<()>> {
        bail_if!(block_migrating && ten.migrating_read_only, DbError::ReadOnly);
        let g = rt.sql.txn_manager().acquire_tenant_write_gate(ten.tenant_id).await;
        check_tenant_writable(rt, ten, block_migrating).await?; Ok(g)
    }
    async fn try_write_gate(rt: &NodeRuntime, ten: &TenantContext, block_migrating: bool) -> DbResult<tokio::sync::OwnedRwLockReadGuard<()>> {
        let Some(g) = rt.sql.txn_manager().try_acquire_tenant_write_gate(ten.tenant_id) else {
            return Err(busy_err(format!("tenant '{}' write gate busy during migration — retry", ten.tenant_slug)));
        };
        check_tenant_writable(rt, ten, block_migrating).await?; Ok(g)
    }
    async fn resolve_id_gated(rt: &NodeRuntime, t: &TableTarget) -> DbResult<(TenantContext, TableId, tokio::sync::OwnedRwLockReadGuard<()>)> {
        let (ten, tid) = resolve_id(rt, t).await?; let wg = write_gate(rt, &ten, false).await?; Ok((ten, tid, wg))
    }
    async fn reconcile_table(rt: &NodeRuntime, e: DdlEntry, schema: Option<TableSchema>, published: bool) -> DbResult<Option<(TenantId, TableId)>> {
        let ten = resolve_tenant(rt, &e.tenant).await?; let _wg = try_write_gate(rt, &ten, true).await?;
        let (keep, prev) = if published { (e.after, e.before) } else { (e.before, e.after) }; if published {
            let (cat, tm) = (rt.sql.catalog(), rt.sql.txn_manager()); let cur = cat.get_table(ten.tenant_id, &e.db, &e.name, None).await?;
            bail_if!(cur.as_ref().is_some_and(|s| s.table_id != e.table_id || s.partition.is_none()), DbError::TableExists(e.name));
            if schema.is_some() || (keep == 0 && cur.is_some()) {
                let (raw, lm) = (tm.begin_ephemeral_internal(&ten, IsolationLevel::RepeatableRead, false)?, tm.lock_manager());
                let mut tx = simpledb_txn::EphemeralTxGuard::new(tm, raw); if let Some(s) = schema {
                    let bad = s.table_id != e.table_id || s.name != e.name || s.partition.as_ref().is_none_or(|p| p.physical_id(s.table_id) != keep);
                    bail_if!(bad, cor_err("invalid DDL schema")); if cat.get_database(ten.tenant_id, &e.db, Some(&*tx)).await?.is_none() {
                        let _ = cat.create_database(ten.tenant_id, &e.db, true, &mut tx, lm).await?;
                    }
                    cat.upsert_distributed_table_schema(ten.tenant_id, &e.db, s, &mut tx, lm).await?;
                } else if cat.drop_table(ten.tenant_id, &e.db, &e.name, true, &mut tx, lm).await?.is_some_and(|s| s.table_id != e.table_id || s.partition.is_none()) {
                    return Err(conflict_err("table changed during DDL"));
                }
                tx.commit(Durability::Sync, None).await?;
            }
        } else if e.before == 0 {
            let (cat, tm) = (rt.sql.catalog(), rt.sql.txn_manager());
            if let Some(cur) = cat.get_table(ten.tenant_id, &e.db, &e.name, None).await?
                && cur.table_id == e.table_id
                && cur.partition.is_some()
            {
                let (raw, lm) = (tm.begin_ephemeral_internal(&ten, IsolationLevel::RepeatableRead, false)?, tm.lock_manager());
                let mut tx = simpledb_txn::EphemeralTxGuard::new(tm, raw);
                let _ = cat.drop_table(ten.tenant_id, &e.db, &e.name, true, &mut tx, lm).await?;
                tx.commit(Durability::Sync, None).await?;
            }
        }
        if prev != 0 && prev != keep {
            bail_if!(prev < 1 << 31, cor_err("invalid retired prefix"));
            // RTR-P1-2: Clear retired physical table locks so orphaned locks never pin SafeTs/GC.
            if let Some(lt) = rt.sql.storage().lock_table() { lt.clear_table(ten.tenant_id, prev); }
            return Ok(Some((ten.tenant_id, prev)));
        }
        Ok(None)
    }
    async fn purge_retired_table(rt: &NodeRuntime, tid: TenantId, prev: TableId) -> DbResult<()> {
        let _wg = rt.sql.txn_manager().acquire_tenant_write_gate(tid).await; let st = rt.sql.storage();
        let scope = simpledb_storage::TenantScopedStorage::new(st.clone(), tid); let pfx = codec::encode_table_all_data_prefix(tid, prev);
        let end = codec::prefix_end(&pfx).ok_or_else(|| cor_err("invalid storage prefix"))?; let (mut cur, mut pend) = (pfx, false); loop {
            let batch = scope.scan_limit(&cur, &end, st.visible_lsn(), 2048).await?; when!(batch.is_empty() => break);
            let last = batch.len() < 2048; cur = next_key_after(&[], &batch.last().unwrap().0);
            let ops = batch.into_iter().map(|(key, _)| WriteOp::Delete { key }).collect();
            scope.commit_ops(ops, if last { Durability::Sync } else { Durability::Async }).await?; pend = !last; when!(last => break);
        }
        if pend { scope.commit_ops(Vec::new(), Durability::Sync).await?; }
        Ok(())
    }
    async fn stage_op(rt: &NodeRuntime, sch: &TableSchema, ten: &TenantContext, sts: u64, op: DistWriteOp, init: &[PercolatorMutation]) -> DbResult<(Vec<u64>, Vec<PercolatorMutation>, Vec<(Option<Row>, Option<Row>)>)> {
        let (eng, mut ov, tid) = (rt.sql.storage(), overlay_map(init), ten.tenant_id);
        let mk_budget = || dist_cell::CellBudget::for_tenant_with_global(ten, rt.sql.tenant_mem_counter(tid), rt.sql.global_mem_budget()); match op {
            DistWriteOp::SqlStatements(stmts) => {
                let (mut aff, mut muts, mut ds) = (Vec::with_capacity(stmts.len()), vec![], vec![]); for (sql, ps) in stmts {
                    let (o, m, d) = dist_cell::cell_stage_dml_budgeted(eng, sch, tid, &sql, &ps, sts, &mut ov, mk_budget()).await?;
                    aff.push(o.rows_affected); muts.extend(m); ds.extend(d);
                }
                Ok((aff, muts, ds))
            }
            DistWriteOp::InsertRows { rows, ignore } => {
                let (a, m) = dist_cell::cell_stage_insert_rows_budgeted(eng, sch, tid, &rows, ignore, sts, &mut ov, mk_budget()).await?;
                let mut ds = Vec::new(); if sch.indexes.iter().any(|i| i.is_global) {
                    for x in &m {
                        if x.logical_key.first() == Some(&codec::MVCC_SUBTAG_ROW) && let MutationKind::Put(row) = &x.kind {
                            ds.push((None, Some(dist_cell::decode_row_inline(sch, row)?)));
                        }
                    }
                }
                Ok((vec![a], m, ds))
            }
            DistWriteOp::UpsertRows { rows, replace_into, on_dup_sql, row_alias, col_aliases } => {
                let (a, m, ds) = dist_cell::cell_stage_upsert_rows_budgeted(
                    eng, sch, tid, &rows, replace_into, on_dup_sql.as_deref(),
                    row_alias.as_deref(), col_aliases.as_deref(), sts, &mut ov, mk_budget(),
                ).await?;
                Ok((vec![a], m, ds))
            }
            DistWriteOp::RawMutations(m) => Ok((vec![m.len() as u64], m, vec![])),
            DistWriteOp::RawMutationsAt(ms) => { let m: Vec<_> = ms.into_iter().map(|(m, _)| m).collect(); Ok((vec![m.len() as u64], m, vec![])) }
        }
    }
    #[allow(clippy::type_complexity)] async fn exec_local_batch(rt: &NodeRuntime, sts: u64, min_c: u64, groups: Vec<(TableTarget, u32, Vec<(PercolatorMutation, u64)>)>) -> DbResult<DistRpcResp> {
        let store = rt.sql.storage(); chk_gc_sp(store.as_ref(), sts)?;
        let (mut ten, mut batches, mut c_ts) = (None::<TenantContext>, Vec::with_capacity(groups.len()), HashMap::new());
        for (target, pid, tagged) in groups {
            let (t, id) = resolve_id(rt, &target).await?; let mut muts = Vec::with_capacity(tagged.len());
            for (m, ts) in tagged { when!(ts > 0 => { c_ts.entry((id, m.logical_key.clone())).and_modify(|v: &mut u64| *v = (*v).min(ts)).or_insert(ts); }); muts.push(m); }
            bail_if!(ten.as_ref().is_some_and(|v| v.tenant_id != t.tenant_id) || (id == 0 && !valid_decision_muts(&muts)), unsup_err("invalid atomic batch"));
            if let Some(ref mut cur) = ten { cur.migrating_read_only |= t.migrating_read_only; when!(cur.tenant_slug.is_empty() => cur.tenant_slug = t.tenant_slug); } else { ten = Some(t); }
            batches.push((id, pid, muts));
        }
        let ten = ten.ok_or_else(|| unsup_err("empty batch"))?; let _wg = write_gate(rt, &ten, true).await?;
        for (id, _, muts) in &batches { when!(*id != 0 => check_dist_quota(rt, &ten, muts)?); }
        store.lock_table().ok_or(DbError::ReadOnly)?.observe_ts(min_c.saturating_sub(1));
        input_result(PercolatorStorage::new(store.clone()).commit_local_inputs(ten.tenant_id, sts, batches, &c_ts).await, |cts| DistRpcResp::Ok(cts, cts))
    }
    async fn dispatch_read_op(rt: &NodeRuntime, tenant: String, db: String, rts: u64, op: DistReadOp) -> DbResult<ReadOpOut> {
        let eng = rt.sql.storage(); match op {
            DistReadOp::PartialAgg(tbl, plan, ov) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                let cacheable = ov.is_empty() && partial_agg_is_copr_cacheable(&plan);
                rt.copr_cache.exec_cached(eng, t.tenant_id, &s, rts, 1, cacheable, &plan, || async {
                    let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                    let resp = DistRpcResp::PartialAgg(
                        simpledb_sql::partial_agg::execute_partial_agg_with_overlay_budgeted(eng, &s, t.tenant_id, &plan, rts, &overlay_map(&ov), b).await?,
                    );
                    Ok((resp, None, true))
                }).await
            }
            DistReadOp::IndexOwners(tbl, pfx, n, uniq) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                Ok(ReadOpOut::Resp(DistRpcResp::Rows(vec![], dist_cell::scan_index_owners(eng, &s, t.tenant_id, &pfx, n, uniq, rts).await?), None))
            }
            DistReadOp::SelectKeys(tbl, sql, ps, ks) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?; let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                Ok(ReadOpOut::Resp(rows_resp(dist_cell::select_with_keys_budgeted(eng, &s, t.tenant_id, &sql, &ps, rts, &HashMap::new(), Some(ks), b).await?), None))
            }
            DistReadOp::Select(tbl, sql, ps, ov) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                let cacheable = ov.is_empty() && sql_is_copr_cacheable(&sql);
                let key_pair = (&sql, &ps);
                rt.copr_cache.exec_cached(eng, t.tenant_id, &s, rts, 2, cacheable, &key_pair, || async {
                    let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                    let (out, dep) = dist_cell::select_with_keys_budgeted_dep(eng, &s, t.tenant_id, &sql, &ps, rts, &overlay_map(&ov), None, b).await?;
                    // Only cache scan/TopN/range coprocessor results (`dep.is_none()`); point-gets
                    // return `dep.is_some()` and must not evict hot summaries or bypass history checks.
                    let allow = dep.is_none();
                    Ok((rows_resp(out), dep, allow))
                }).await
            }
            DistReadOp::ColocatedJoin(lt, rt_n, sql, ps) => {
                let ((t, ls), (_, rs)) = (resolve_tbl(rt, &lt).await?, resolve_tbl(rt, &rt_n).await?);
                let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                Ok(ReadOpOut::Resp(input_result(dist_cell::cell_execute_colocated_join_budgeted(eng, &ls, &rs, t.tenant_id, &sql, &ps, rts, b).await, rows_resp)?, None))
            }
            DistReadOp::ScanAllRows(tbl) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                let rows = dist_cell::scan_all_partition_rows_budgeted(eng, &s, t.tenant_id, rts, b).await?;
                let cols = s.columns.iter().map(|c| col_meta(c.name.clone(), c.data_type.to_string())).collect(); Ok(ReadOpOut::Resp(DistRpcResp::Rows(cols, rows), None))
            }
            DistReadOp::JoinPage(tbl, after, scan) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                let compiled = scan.compile(&s)?;
                let (rows, next) = scan_row_page_bounded(eng, &s, t.tenant_id, rts, after, compiled.pk_range(), compiled.needed_mask(), None, Some(&compiled)).await?;
                Ok(ReadOpOut::Resp(DistRpcResp::RowPage(rows, next), None))
            }
            DistReadOp::ScanPage(tbl, after, projection) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?;
                if let Some(ref keep) = projection { bail_if!(keep.len() != s.columns.len(), sem_err("invalid projection")); }
                let (rows, next) = scan_row_page(eng, &s, t.tenant_id, rts, after, projection.as_deref(), None).await?;
                Ok(ReadOpOut::Resp(DistRpcResp::RowPage(rows, next), None))
            }
            DistReadOp::PartitionWeights(tbl, after) => {
                let (t, s) = resolve_tbl(rt, &tbl).await?; let mut weights = HashMap::new();
                let (_, next) = scan_row_page(eng, &s, t.tenant_id, rts, after, None, Some(&mut weights)).await?;
                Ok(ReadOpOut::Resp(DistRpcResp::PartitionWeights(weights.into_iter().collect(), next), None))
            }
            DistReadOp::ScanUnpartTable(tbl) => {
                let ten = resolve_tenant(rt, &tenant).await?; let snap = rt.sql.txn_manager().pin_read_snapshot();
                let snap_lsn = snap.read_ts(); let sch = rt.sql.catalog()
                    .get_table_arc_at(ten.tenant_id, &db, &tbl, None, Some(snap_lsn)).await?.ok_or_else(|| DbError::TableNotFound(tbl.clone()))?;
                let mut opts = unpart_opts(db); opts.as_of_lsn = Some(snap_lsn); let o = rt.sql
                    .execute(&ten, opts, &format!("SELECT * FROM {}", quote_ident(&tbl)), &[]).await?;
                Ok(ReadOpOut::Resp(DistRpcResp::UnpartTable((*sch).clone(), o.columns, o.rows), None))
            }
            DistReadOp::CellTask(pt, st, spec) => {
                let (t, ps) = resolve_tbl(rt, &pt).await?;
                let ss = match st {
                    Some(ref sec) => Some(resolve_tbl(rt, sec).await?.1),
                    None => None,
                };
                let b = dist_cell::CellBudget::for_tenant_with_global(&t, rt.sql.tenant_mem_counter(t.tenant_id), rt.sql.global_mem_budget());
                let res = cell_task::execute_cell_task(eng, &ps, ss.as_deref(), t.tenant_id, rts, spec, b).await;
                Ok(ReadOpOut::Resp(input_result(res, DistRpcResp::CellTask)?, None))
            }
        }
    }
    async fn dispatch_rpc_wire(st: &AppState, req: DistRpcReq) -> DbResult<DistRpcWire> {
        if matches!(req, DistRpcReq::PartialRead(..)) {
            return dispatch_read_wire(st, st.current_runtime(), req).await;
        }
        Ok(DistRpcWire::Resp(dispatch_rpc(st, req).await?))
    }
    /// Both transports use this exact snapshot, including its GC pin and durability barrier.
    pub(crate) async fn dispatch_read_wire(st: &AppState, rt: Arc<NodeRuntime>, req: DistRpcReq) -> DbResult<DistRpcWire> {
        if let DistRpcReq::PartialRead(tenant, db, rts, wait_ms, op) = req {
            let store = rt.sql.storage();
            let _snap_pin = rt.sql.txn_manager().pin_read_snapshot();
            let _sr = rt.control.schema_gate.read().await;
            bail_if!(rt.role == NodeRole::Primary && st.is_primary_fenced(&rt), busy_err("primary fenced"));
            if rt.role == NodeRole::Replica {
                if store.safe_ts() < rts && wait_ms > 0 {
                    let wait = Duration::from_millis(wait_ms.min(50));
                    if let Some(mut rx) = store.subscribe_safe_ts() { let _ = tokio::time::timeout(wait, rx.wait_for(|&cur| cur >= rts)).await; }
                }
                let cur = store.safe_ts(); bail_if!(cur < rts, DbError::ReplicaStale { local_lsn: cur, required_lsn: rts });
            }
            chk_gc_sp(store.as_ref(), rts)?;
            let out = dispatch_read_op(&rt, tenant, db, rts, op).await?;
            let dep = match &out { ReadOpOut::Resp(_, d) | ReadOpOut::PreEncoded(_, d) => *d };
            if rt.role == NodeRole::Primary {
                rt.control.persist_read_ts_floor(store.as_ref(), rts).await?;
                store.ensure_external_read_durable(dep.unwrap_or_else(|| store.visible_lsn())).await?;
            }
            return Ok(match out {
                ReadOpOut::Resp(r, _) => DistRpcWire::Resp(r),
                ReadOpOut::PreEncoded(b, _) => DistRpcWire::PreEncodedOk(b),
            });
        }
        Err(sem_err("expected a distributed read"))
    }
    async fn dispatch_rpc(st: &AppState, req: DistRpcReq) -> DbResult<DistRpcResp> {
        let rt = st.current_runtime(); let store = rt.sql.storage(); let perc = || PercolatorStorage::new(store.clone());
        // RTR-P0-2: Guard all primary RPCs (incl. CheckTxnStatus/CheckSecondaries/Primary SafeTs).
        let needs_p = !matches!(req, DistRpcReq::AuthenticateTenant(..) | DistRpcReq::PartialRead(..))
            && !(matches!(req, DistRpcReq::SafeTs(..)) && rt.role == NodeRole::Replica);
        if needs_p {
            bail_if!(rt.role != NodeRole::Primary, DbError::ReadOnly); bail_if!(st.is_primary_fenced(&rt), busy_err("primary fenced — retry"));
        }
        // Wait without pinning a storage snapshot or holding the schema gate.
        let _snap_pin = (!matches!(req, DistRpcReq::AcquirePessimisticLock { .. } | DistRpcReq::ReleasePessimisticLock(..)))
            .then(|| rt.sql.txn_manager().pin_read_snapshot());
        let _sr = match &req {
            DistRpcReq::Stage(..) | DistRpcReq::ExecPrewrite(..) | DistRpcReq::PartialRead(..)
            | DistRpcReq::LoadGeneration(..) | DistRpcReq::CopyGenerationPage { .. }
            | DistRpcReq::LocalBatch(..) | DistRpcReq::LocalBatchAt(..) | DistRpcReq::Commit2pc(..)
            | DistRpcReq::ResolveLock(..) | DistRpcReq::Rollback2pc(..) | DistRpcReq::CheckTxnStatus(..)
            | DistRpcReq::CheckSecondaries(..) => Some(rt.control.schema_gate.read().await), _ => None,
        }; let _sw = match &req { DistRpcReq::ApplyDdl(..) => Some(rt.control.schema_gate.write().await), _ => None };
        match req {
            DistRpcReq::AcquirePessimisticLock { target, start_ts, for_update_ts, primary_key, primary_partition, ttl_ms, wait_timeout_ms, keys } => {
                chk_gc_sp(store.as_ref(), start_ts)?; let (ten, table_id) = resolve_id(&rt, &target).await?;
                let _wg = write_gate(&rt, &ten, true).await?; let wait = Duration::from_millis(wait_timeout_ms.clamp(10, 30_000)); let locked = perc()
                    .acquire_pessimistic_locks(ten.tenant_id, table_id, start_ts, for_update_ts, primary_key, primary_partition, ttl_ms, &keys, wait)
                    .await?;
                Ok(DistRpcResp::PessimisticLocked(locked))
            }
            DistRpcReq::ReleasePessimisticLock(target, start_ts, keys) => {
                let (ten, table_id) = resolve_id(&rt, &target).await?;
                let released = perc().release_pessimistic_locks(ten.tenant_id, table_id, start_ts, &keys); Ok(DistRpcResp::Resolved(released))
            }
            DistRpcReq::ExportSplitSnapshot { split_id, source_cell, target, clip_start, clip_end } => {
                let (ten, table_id) = resolve_id(&rt, &target).await?; let primary = rt.primary_storage.as_ref().ok_or(DbError::ReadOnly)?;
                let desc = primary.export_zero_copy_split_snapshot(split_id, source_cell, ten.tenant_id, table_id, clip_start, clip_end).await?;
                Ok(DistRpcResp::SplitSnapshot(desc))
            }
            DistRpcReq::InstallSplitSnapshot(desc) => {
                let primary = rt.primary_storage.as_ref().ok_or(DbError::ReadOnly)?;
                let installed = primary.install_zero_copy_split_ssts(&desc).await? as u64;
                store.bump_copr_epoch();
                rt.copr_cache.invalidate_all();
                Ok(DistRpcResp::Ok(installed, store.visible_lsn()))
            }
            DistRpcReq::ExportSplitDelta { split_id, target, after_lsn, clip_start, clip_end } => {
                let (ten, table_id) = resolve_id(&rt, &target).await?; let primary = rt.primary_storage.as_ref().ok_or(DbError::ReadOnly)?;
                let batch = primary.export_split_delta(split_id, ten.tenant_id, table_id, after_lsn, clip_start.as_deref(), clip_end.as_deref())
                    .await?;
                Ok(DistRpcResp::SplitDelta(batch))
            }
            DistRpcReq::ApplySplitDelta(batch) => {
                let primary = rt.primary_storage.as_ref().ok_or(DbError::ReadOnly)?; let ops = batch.ops.len() as u64;
                let lsn = primary.apply_split_delta(batch).await?; Ok(DistRpcResp::Ok(lsn, ops))
            }
            DistRpcReq::TrimSplitSource { target, clip_start, clip_end } => {
                let _sw = rt.control.schema_gate.write().await; let (ten, table_id, _wg) = resolve_id_gated(&rt, &target).await?;
                let primary = rt.primary_storage.as_ref().ok_or(DbError::ReadOnly)?; let trimmed = primary
                    .trim_split_source_range(ten.tenant_id, table_id, clip_start.as_deref(), clip_end.as_deref()).await? as u64;
                store.bump_copr_epoch();
                rt.copr_cache.invalidate_all();
                Ok(DistRpcResp::Ok(store.visible_lsn(), trimmed))
            }
            DistRpcReq::TableStats(target, read_ts) => {
                let (ten, sch) = resolve_tbl(&rt, &target).await?;
                let pfx = codec::encode_mvcc_write_subtag_prefix(ten.tenant_id, sch.table_id, codec::MVCC_SUBTAG_ROW);
                let end = codec::prefix_end(&pfx).ok_or_else(|| cor_err("invalid stats prefix"))?;
                let approx_entries = store.approx_range_entries(&pfx, &end); let range_col = match sch.partition.as_ref().map(|p| &p.strategy) {
                    Some(simpledb_catalog::PartitionStrategy::Range { column, .. }) => sch.column_index(column), _ => None,
                }; let (mut sampled, mut sample_bytes, mut range_vals) = (0u64, 0u64, Vec::new());
                let eff_ts = if read_ts > 0 { read_ts } else { store.visible_lsn() };
                // Sample across SST index/MemTable boundaries spanning the full keyspace so
                // `sample_midpoint` reflects the true ~50% midpoint instead of row 128.
                let bounds = store.sample_range_boundaries(&pfx, &end, 32).await;
                let blen = bounds.len();
                let (buckets, per_bucket, exact_full_scan) = if blen >= 2 && approx_entries > 256 {
                    (bounds, (256usize / blen).clamp(1, 8), false)
                } else {
                    (vec![pfx], 256, true)
                };
                for bk in &buckets {
                    let mut bucket_n = 0usize;
                    let _ = perc().mvcc_visit_puts(ten.tenant_id, sch.table_id, bk, &end, eff_ts, |_, raw| {
                        sampled += 1; bucket_n += 1; sample_bytes = sample_bytes.saturating_add(raw.len() as u64 + 32);
                        if let Some(ci) = range_col && let Ok(row) = dist_cell::decode_row_inline(&sch, raw)
                            && let Some(v) = row.get(ci) && !v.is_null()
                        { range_vals.push(v.clone()); }
                        Ok(bucket_n < per_bucket)
                    }).await;
                }
                let exact_full_scan = exact_full_scan && sampled < 256;
                let approx_bytes = if sampled == 0 { 0 } else if exact_full_scan { sample_bytes } else { (sample_bytes / sampled).saturating_mul(approx_entries.max(sampled)) };
                let sample_midpoint = if range_vals.len() >= 2 { range_vals.sort(); Some(range_vals[range_vals.len() / 2].clone()) } else { None };
                Ok(DistRpcResp::TableStats { approx_bytes, approx_entries: approx_entries.max(sampled), sample_midpoint })
            }
            DistRpcReq::Control(cmd) => rt.control.execute(&rt, cmd).await, DistRpcReq::AuthenticateTenant(slug, bearer) => {
                let mut h = HeaderMap::new();
                h.insert(HDR_TENANT, HeaderValue::from_str(&slug).map_err(|_| DbError::Unauthorized("invalid tenant header".into()))?);
                if let Some(tok) = bearer {
                    h.insert(header::AUTHORIZATION, HeaderValue::from_str(&format!("Bearer {tok}")).map_err(|_| DbError::Unauthorized("invalid authorization header".into()))?);
                }
                Ok(DistRpcResp::Authenticated(crate::server::authenticate_tenant(st, &rt, &h).await.map_err(|e| e.0)?))
            }
            DistRpcReq::DraftTable(tgt, base_sql, gid, mut spec, group) => {
                let ten = resolve_tenant(&rt, &tgt.tenant).await?;
                let ex = rt.sql.catalog().get_table_arc(ten.tenant_id, &tgt.db, &tgt.table, None).await?.is_some();
                bail_if!(ex, DbError::TableExists(tgt.table));
                let mut sch = rt.sql.draft_partitioned_table(&ten, &tgt.db, &tgt.table, &base_sql).await?;
                if let simpledb_catalog::PartitionStrategy::Range { ref column, ref mut ranges } = spec.strategy && let Some(ci) = sch.column_index(column) {
                    let col = &sch.columns[ci]; for r in ranges.iter_mut() {
                        if let Some(ref mut ub) = r.upper_bound {
                            let c = row_io::cast_column(ub, col)?;
                            *ub = if matches!(col.data_type, simpledb_common::DataType::Enum(_)) { c } else { expr::normalize_datum_for_collation(&c, col.collation) };
                        }
                    }
                }
                spec.validate_against_schema(&sch)?; (sch.table_id, sch.partition, sch.partition_group) = (gid, Some(spec), group);
                Ok(DistRpcResp::Created(ten.tenant_id, sch.db_id, sch))
            }
            DistRpcReq::ApplyDdl(id, entries, published) => {
                if (id & crate::dist_control::F1_TABLE_DDL_TAG) != 0 && entries.len() == 1 {
                    crate::dist_control::seal_table_ddl(store.as_ref(), entries[0].0.table_id, id, published).await?;
                } else {
                    crate::dist_control::seal_ddl(store.as_ref(), id, false).await?;
                    for (e, _) in &entries {
                        crate::dist_control::advance_table_seal(store.as_ref(), e.table_id, id).await?;
                    }
                }
                let mut retired = Vec::new();
                for (e, s) in entries { if let Some(r) = reconcile_table(&rt, e, s, published).await? { retired.push(r); } }
                store.bump_copr_epoch();
                rt.copr_cache.invalidate_all();
                drop(_sw); for (tid, prev) in retired { purge_retired_table(&rt, tid, prev).await?; }
                let v = store.visible_lsn(); Ok(DistRpcResp::Ok(v, v))
            }
            DistRpcReq::SafeTs(safe_ts, gc_sp, req_lsn) => {
                if safe_ts > 0 {
                    if rt.role == NodeRole::Replica { store.advance_replica_safe_ts(safe_ts, req_lsn); } else {
                        rt.control.persist_read_ts_floor(store.as_ref(), safe_ts).await?; let b = store.lock_table().map_or(safe_ts, |lt| {
                            lt.observe_ts(safe_ts); std::sync::atomic::fence(std::sync::atomic::Ordering::SeqCst); lt.compute_safe_ts(safe_ts)
                        }); store.set_safe_ts(b);
                    }
                }
                when!(gc_sp > 0 => store.set_global_gc_safepoint(gc_sp)); let (cur_s, cur_v) = (store.safe_ts(), store.visible_lsn());
                if rt.role == NodeRole::Primary && let Some(p) = &rt.primary_storage && (cur_s > 0 || gc_sp > 0)
                { p.publish_safe_ts_hint(cur_s, cur_v, store.global_gc_safepoint()); }
                Ok(DistRpcResp::Ok(cur_s, cur_v))
            }
            DistRpcReq::Stage(target, sts, op, ov) => {
                chk_gc_sp(store.as_ref(), sts)?; let (t, s) = resolve_tbl(&rt, &target).await?; let _wg = write_gate(&rt, &t, true).await?;
                let (a, m, d) = stage_op(&rt, &s, &t, sts, op, &ov).await?; check_dist_quota(&rt, &t, &m)?;
                rt.control.persist_read_ts_floor(store.as_ref(), sts).await?; store.ensure_external_read_durable(store.visible_lsn()).await?;
                Ok(DistRpcResp::Staged(a, m, d))
            }
            DistRpcReq::HistoryPage(ref tbl, low, high, cursor) => {
                let (t, s) = resolve_tbl(&rt, tbl).await?;
                let bad = low <= store.global_gc_safepoint() || low > high || s.partition.as_ref().is_none_or(|p| p.readable_since > low);
                bail_if!(bad, DbError::TransactionAborted("requested history unavailable".into()));
                let (rows, next) = perc().row_history_page(t.tenant_id, s.table_id, low, high, cursor).await?;
                rt.control.persist_read_ts_floor(store.as_ref(), high).await?; store.ensure_external_read_durable(store.visible_lsn()).await?;
                Ok(DistRpcResp::HistoryPage(rows, next))
            }
            DistRpcReq::RestoreCheck(slug, names) => {
                let (ten, cat) = (resolve_tenant(&rt, &slug).await?, rt.sql.catalog());
                for (db, name) in names { bail_if!(cat.get_table(ten.tenant_id, &db, &name, None).await?.is_some(), DbError::TableExists(name)); }
                Ok(DistRpcResp::Ok(ten.tenant_id, 0))
            }
            DistRpcReq::LoadGeneration(id, slug, sch, cell, sts, rows) => {
                crate::dist_control::seal_ddl(store.as_ref(), id, true).await?; let ten = resolve_tenant(&rt, &slug).await?;
                let (cts, n, _) = load_generation_rows(&rt, &ten, sch, &cell, sts, rows, false).await?; Ok(DistRpcResp::Ok(cts, n))
            }
            DistRpcReq::CopyGenerationPage { job, source, dest, cell, snapshot, after, start_ts } => {
                crate::dist_control::seal_ddl(store.as_ref(), job, true).await?; chk_gc_sp(store.as_ref(), snapshot)?;
                let (ten, old) = resolve_tbl(&rt, &source).await?; let p = dest.partition.as_ref().ok_or_else(|| sem_err("missing placement"))?;
                bail_if!(source.stamp.map(|s| s.0) != Some(dest.table_id) || old.table_id != p.previous_storage_id
                    || p.storage_id == 0 || p.storage_id == old.table_id, conflict_err("generation changed"));
                let mut weights = HashMap::new();
                let (rows, next) = scan_row_page(store, &old, ten.tenant_id, snapshot, after, None, Some(&mut weights)).await?;
                let (high, _, moved) = load_generation_rows(&rt, &ten, dest, &cell, start_ts, rows, true).await?;
                rt.control.persist_read_ts_floor(store.as_ref(), snapshot).await?; store.ensure_external_read_durable(store.visible_lsn()).await?;
                Ok(DistRpcResp::CopiedPage { high, moved, next, weights: weights.into_iter().collect() })
            }
            DistRpcReq::LocalBatch(sts, min_c, gs) => exec_local_batch(&rt, sts, min_c, gs.into_iter().map(|(t, p, ms)| (t, p, ms.into_iter().map(|m| (m, 0)).collect())).collect()).await,
            DistRpcReq::LocalBatchAt(sts, min_c, gs) => exec_local_batch(&rt, sts, min_c, gs).await,
            DistRpcReq::InspectTables(tables) => {
                let (lt, mut cache, mut local) = (store.lock_table().ok_or(DbError::ReadOnly)?, HashMap::new(), Vec::with_capacity(tables.len()));
                let mut tid_slug: HashMap<u64, String> = HashMap::new();
                for (slug, tbl) in &tables {
                    let tid = if let Some(&v) = cache.get(slug.as_str()) { v } else {
                        let v = rt.sql.tenants().get_tenant_arc(slug).await?.map(|m| m.tenant_id)
                            .or_else(|| slug.eq_ignore_ascii_case(simpledb_common::DEFAULT_TENANT_SLUG).then_some(simpledb_common::DEFAULT_TENANT_ID));
                        cache.insert(slug.as_str(), v); v
                    };
                    if let Some(tid) = tid { tid_slug.entry(tid).or_insert_with(|| slug.clone()); local.push((tid, *tbl)); }
                }
                let min = lt.min_for_tables(&local);
                let wanted: HashSet<(u64, u32)> = local.iter().copied().collect();
                let out = collect_expired_locks(lt, min, Some(&wanted), |tid| tid_slug.get(&tid).cloned().unwrap_or_default());
                Ok(DistRpcResp::Locks(min, out))
            }
            DistRpcReq::InspectLocks => {
                let lt = store.lock_table().ok_or_else(|| int_err("no lock table"))?;
                let min = lt.min_active_lock_start_ts();
                let tenants = if min.is_some() { rt.sql.tenants().list_tenants_arc().await.unwrap_or_default() } else { Arc::new(Vec::new()) };
                let out = collect_expired_locks(lt, min, None, |tid| {
                    tenants.binary_search_by_key(&tid, |t| t.tenant_id).map(|i| tenants[i].slug.clone())
                        .unwrap_or_else(|_| if tid == simpledb_common::DEFAULT_TENANT_ID { simpledb_common::DEFAULT_TENANT_SLUG.into() } else { String::new() })
                });
                Ok(DistRpcResp::Locks(min, out))
            }
            DistRpcReq::Replay(slug, key, ts) => {
                let t = resolve_tenant(&rt, &slug).await?; let v = perc().mvcc_get_versioned(t.tenant_id, 0, &key, ts).await?;
                rt.control.persist_read_ts_floor(store.as_ref(), ts).await?; store.ensure_external_read_durable(store.visible_lsn()).await?;
                Ok(DistRpcResp::Replay(v))
            }
            DistRpcReq::ExecPrewrite(mut r) => {
                chk_gc_sp(store.as_ref(), r.start_ts)?; let mut c_ts = HashMap::new();
                let op = match std::mem::replace(&mut r.op, DistWriteOp::RawMutations(Vec::new())) {
                    DistWriteOp::RawMutationsAt(ms) => DistWriteOp::RawMutations(ms.into_iter().map(|(m, ts)| { when!(ts > 0 => { c_ts.entry(m.logical_key.clone()).and_modify(|v: &mut u64| *v = (*v).min(ts)).or_insert(ts); }); m }).collect()),
                    other => other,
                }; let (t, table_id, aff, muts, _wg) = if r.target.is_decision() {
                    let t = resolve_tenant(&rt, &r.target.tenant).await?; let wg = write_gate(&rt, &t, true).await?;
                    let DistWriteOp::RawMutations(m) = op else { return Err(unsup_err("invalid decision record")); };
                    bail_if!(!valid_decision_muts(&m), unsup_err("invalid decision key")); (t, 0, vec![], m, wg)
                } else {
                    let (t, s) = resolve_tbl(&rt, &r.target).await?; let wg = write_gate(&rt, &t, true).await?;
                    if r.expected_epoch > 0 && let Some(ref p) = s.partition && p.epoch != r.expected_epoch {
                        return Err(stale_ep_err(s.table_id, r.expected_epoch, p.epoch));
                    }
                    let (aff, m, _) = stage_op(&rt, &s, &t, r.start_ts, op, &[]).await?; check_dist_quota(&rt, &t, &m)?; (t, s.table_id, aff, m, wg)
                }; if r.is_1pc {
                    store.lock_table().ok_or(DbError::ReadOnly)?.observe_ts(r.min_commit_ts.saturating_sub(1));
                    let wk = muts.iter().map(|m| m.logical_key.clone()).collect();
                    let cts = perc().commit_1pc_for_partition_at(t.tenant_id, table_id, r.start_ts, r.primary_partition, muts, &c_ts).await?;
                    return Ok(DistRpcResp::Prewritten(cts, Some(cts), aff, wk));
                }
                let pw = perc().prewrite_at(mk_pw_req(t.tenant_id, table_id, r, muts), &c_ts).await?;
                Ok(DistRpcResp::Prewritten(pw.min_commit_ts, None, aff, pw.written_keys))
            }
            DistRpcReq::Commit2pc(t, sts, cts, ks, sync) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; perc().commit_2pc(ten.tenant_id, tid, sts, cts, &ks, if sync { Durability::Sync } else { Durability::Async }).await?; Ok(DistRpcResp::Ok(cts, store.visible_lsn())) }
            DistRpcReq::Rollback2pc(t, sts, ks) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; perc().rollback_2pc(ten.tenant_id, tid, sts, &ks).await?; let v = store.visible_lsn(); Ok(DistRpcResp::Ok(v, v)) }
            DistRpcReq::CheckTxnStatus(t, pk, sts, caller, rb) => {
                let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?;
                let status = perc().check_txn_status(ten.tenant_id, tid, &pk, sts, caller, now_unix_ms(), rb).await?;
                store.ensure_external_read_durable(store.visible_lsn()).await?; Ok(DistRpcResp::TxnStatus(status))
            }
            DistRpcReq::CheckSecondaries(t, sts, ks) => {
                let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; let out = perc().check_secondary_locks(ten.tenant_id, tid, sts, &ks).await?;
                store.ensure_external_read_durable(store.visible_lsn()).await?; Ok(DistRpcResp::SecondaryCheck(out))
            }
            DistRpcReq::ResolveLock(t, sts, cts, ks) => { let (ten, tid, _wg) = resolve_id_gated(&rt, &t).await?; Ok(DistRpcResp::Resolved(perc().resolve_lock(ten.tenant_id, tid, sts, cts, &ks).await?)) }
            DistRpcReq::PartialRead(tenant, db, rts, wait_ms, op) => {
                bail_if!(rt.role == NodeRole::Primary && st.is_primary_fenced(&rt), busy_err("primary fenced")); if rt.role == NodeRole::Replica {
                    if store.safe_ts() < rts && wait_ms > 0 {
                        let wait = Duration::from_millis(wait_ms.min(50));
                        if let Some(mut rx) = store.subscribe_safe_ts() { let _ = tokio::time::timeout(wait, rx.wait_for(|&cur| cur >= rts)).await; }
                    }
                    let cur = store.safe_ts(); bail_if!(cur < rts, DbError::ReplicaStale { local_lsn: cur, required_lsn: rts });
                }
                chk_gc_sp(store.as_ref(), rts)?;
                let out = dispatch_read_op(&rt, tenant, db, rts, op).await?;
                let exact_dep_lsn = match &out { ReadOpOut::Resp(_, d) | ReadOpOut::PreEncoded(_, d) => *d };
                if rt.role == NodeRole::Primary {
                    rt.control.persist_read_ts_floor(store.as_ref(), rts).await?;
                    let wait_lsn = exact_dep_lsn.unwrap_or_else(|| store.visible_lsn());
                    store.ensure_external_read_durable(wait_lsn).await?;
                }
                match out {
                    ReadOpOut::Resp(r, _) => Ok(r),
                    ReadOpOut::PreEncoded(b, _) => bincode_decode_rpc::<DbResult<DistRpcResp>>(&b)?,
                }
            }
        }
    }
    pub(crate) async fn execute_dist_rpc(st: Arc<AppState>, req: DistRpcReq) -> DbResult<DistRpcResp> {
        match execute_dist_rpc_wire(st, req).await? {
            DistRpcWire::Resp(r) => Ok(r),
            DistRpcWire::PreEncodedOk(b) => bincode_decode_rpc::<DbResult<DistRpcResp>>(&b)?,
        }
    }
    pub(crate) async fn execute_dist_rpc_wire(st: Arc<AppState>, req: DistRpcReq) -> DbResult<DistRpcWire> {
        let txn = matches!(&req, DistRpcReq::ExecPrewrite(..) | DistRpcReq::LocalBatch(..) | DistRpcReq::LocalBatchAt(..)
            | DistRpcReq::Commit2pc(..) | DistRpcReq::ResolveLock(..) | DistRpcReq::Rollback2pc(..)
            | DistRpcReq::CheckTxnStatus(..) | DistRpcReq::CheckSecondaries(..));
        if (txn || matches!(&req, DistRpcReq::LoadGeneration(..) | DistRpcReq::CopyGenerationPage { .. }))
            && let Some(p) = &st.current_runtime().primary_storage
        { p.wait_for_wal_progress().await; }
        // Keep latches until WAL completion even if the Router goes
        // away. This includes single-Cell batches with replay rows.
        if txn || matches!(&req, DistRpcReq::Control(crate::dist_control::Control::ReplayOwner(..))) {
            tokio::spawn(async move { dispatch_rpc_wire(&st, req).await }).await.map_err(int_err)?
        } else { dispatch_rpc_wire(&st, req).await }
    }
    async fn handle_dist_rpc(State(st): State<Arc<AppState>>, h: HeaderMap, body: Body) -> Response {
        let g = header_str(&h, INTERNAL_HDR_TOKEN).or_else(|| extract_bearer_token(&h));
        let wire_res: DbResult<DistRpcWire> = match verify_internal_token(&st, g) {
            Err(e) => Err(e), Ok(()) => {
                let b = match crate::server::read_body_limited(body, MAX_DIST_RPC_BYTES as usize).await { Ok(b) => b, Err(code) => return code.into_response() };
                async { let req = bincode_decode_rpc(&b)?; execute_dist_rpc_wire(st, req).await }.await
            }
        };
        let encoded = match wire_res {
            Ok(DistRpcWire::PreEncodedOk(bs)) => Ok(bs),
            Ok(DistRpcWire::Resp(r)) => bincode_encode_ok_resp(&r),
            Err(e) => bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_DIST_RPC_BYTES)
                .serialize(&Err::<DistRpcResp, DbError>(e)).map(Bytes::from).map_err(|err| DbError::Internal(format!("bincode: {err}"))),
        };
        match encoded {
            Ok(bs) => (StatusCode::OK, [(header::CONTENT_TYPE, "application/octet-stream")], bs).into_response(),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()).into_response(),
        }
    }
}
fn collect_expired_locks(
    lt: &simpledb_storage::CellLockTable,
    min: Option<u64>,
    wanted: Option<&HashSet<(u64, u32)>>,
    mut slug_for: impl FnMut(u64) -> String,
) -> Vec<PendingLock> {
    let mut out = Vec::new();
    if min.is_none() { return out; }
    let mut seen = HashSet::new();
    for (key, lock) in lt.expired_locks(now_unix_ms()) {
        if let Some((tenant_id, table_id, _)) = codec::parse_mvcc_lock_key(&key)
            && wanted.is_none_or(|w| w.contains(&(tenant_id, table_id)))
            && seen.insert((tenant_id, table_id, lock.start_ts))
        {
            out.push(mk_pending_lock(tenant_id, slug_for(tenant_id), table_id, lock.start_ts, lock.primary_key.clone(), lock.primary_partition));
            when!(out.len() == 128 => break);
        }
    }
    out
}
pub(crate) fn verify_internal_token(st: &AppState, given: Option<&str>) -> DbResult<()> {
    match st.auth_cfg.admin_token.as_deref() {
        Some("") => Err(unauth_err("internal RPC disabled: empty admin_token")),
        Some(exp) if !match_secret(Some(exp), given) => { Err(unauth_err("invalid internal RPC auth token")) }
        None if st.auth_cfg.auth_enabled || st.oidc.is_some() => { Err(unauth_err("internal RPC disabled: admin_token required")) }
        _ => Ok(()),
    }
}

#[tokio::test]
async fn local_batch_finishes_after_router_cancels_its_wait() {
    let node = crate::start_primary_node("127.0.0.1:0".parse().unwrap(), "cell-1", Default::default(), Default::default(), Default::default()).await
    .unwrap(); let rt = node.state.current_runtime(); for (index, sts) in [100, 200].into_iter().enumerate() {
        let mut key = vec![3; 33]; key[1] = index as u8; let key = Bytes::from(key); let target = TableTarget::new("default", "", "");
        let value = Bytes::from_static(b"decision"); let m = PercolatorMutation { logical_key: key.clone(), kind: MutationKind::Put(value.clone()) };
        let req = if index == 0 { DistRpcReq::LocalBatch(sts, sts + 1, vec![(target, 0, vec![m])]) } else { DistRpcReq::LocalBatchAt(sts, sts + 1, vec![(target, 0, vec![(m, sts)])]) };
        // Hold dispatch at the schema gate, then drop just the response
        // future. The accepted batch must still finish after the gate opens.
        let gate = rt.control.schema_gate.write().await; let mut response = Box::pin(handle_dist_rpc(
            State(Arc::new(node.state.clone())), HeaderMap::new(), Body::from(bincode::serialize(&req).unwrap()),
        )); assert!(futures::poll!(response.as_mut()).is_pending()); drop(response); drop(gate); tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let clock = rt.sql.storage().lock_table().unwrap().max_read_ts();
                let read = DistRpcReq::Replay("default".into(), key.clone(), clock.max(sts) + 2); match dispatch_rpc(&node.state, read).await {
                    Ok(DistRpcResp::Replay(Some((_, v)))) => { assert_eq!(v, value); break; }
                    Ok(DistRpcResp::Replay(None)) | Err(DbError::KeyLocked { .. }) => { tokio::time::sleep(Duration::from_millis(2)).await; }
                    other => panic!("unexpected batch replay: {other:?}"),
                }
            }
        }).await.unwrap();
    }
    node.shutdown().await;
}

#[cfg(test)]
mod wire_compat_tests {
    use super::wire::*;
    use super::{MAX_DIST_RPC_BYTES, bincode_decode_rpc};
    use bincode::Options as _;
    use bytes::Bytes;
    use simpledb_common::Datum;

    fn encode_fixint<T: serde::Serialize>(v: &T) -> Vec<u8> {
        bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_DIST_RPC_BYTES).serialize(v).unwrap()
    }

    fn variant_tag(raw: &[u8]) -> u32 {
        u32::from_le_bytes(raw[..4].try_into().unwrap())
    }

    #[test]
    fn golden_dist_rpc_wire_discriminants_and_roundtrip() {
        let sample_schema = simpledb_catalog::TableSchema {
            default_collation: Default::default(), table_id: 1, db_id: 1, name: "t".into(),
            columns: vec![], primary_key: vec![], has_implicit_rowid: false, indexes: vec![],
            foreign_keys: vec![], check_constraints: vec![], has_inbound_fks: false, has_triggers: false,
            next_col_id: 1, next_index_id: 1, blob_inline_threshold_bytes: 4096,
            partition: None, schema_version: 1, partition_group: None, comment: None, created_at_unix: 0,
        };
        // Pin critical enum variant ordinals so accidental reordering breaks CI immediately.
        let req_cases: Vec<(u32, DistRpcReq)> = vec![
            (0, DistRpcReq::AuthenticateTenant("default".into(), Some("tok".into()))),
            (3, DistRpcReq::SafeTs(100, 50, 10)),
            (6, DistRpcReq::Commit2pc(TableTarget::new("default", "default", "t"), 10, 20, vec![Bytes::from_static(b"k")], true)),
            (14, DistRpcReq::InspectLocks),
            (17, DistRpcReq::LoadGeneration(7, "default".into(), sample_schema, "cell-1".into(), 99, vec![vec![Datum::Int64(1)]])),
            (22, DistRpcReq::AcquirePessimisticLock {
                target: TableTarget::new("default", "default", "t"), start_ts: 1, for_update_ts: 2,
                primary_key: Bytes::from_static(b"pk"), primary_partition: 0, ttl_ms: 3000, wait_timeout_ms: 1000, keys: vec![Bytes::from_static(b"pk")],
            }),
            (23, DistRpcReq::ReleasePessimisticLock(TableTarget::new("default", "default", "t"), 1, vec![Bytes::from_static(b"pk")])),
            (29, DistRpcReq::TableStats(TableTarget::new("default", "default", "t"), 42)),
        ];
        for (expected_tag, req) in req_cases {
            let bytes = encode_fixint(&req);
            assert_eq!(variant_tag(&bytes), expected_tag, "DistRpcReq variant tag drifted for {req:?}");
            let decoded: DistRpcReq = bincode_decode_rpc(&bytes).unwrap();
            assert_eq!(encode_fixint(&decoded), bytes, "DistRpcReq roundtrip mismatch for tag {expected_tag}");
        }

        let resp_cases: Vec<(u32, DistRpcResp)> = vec![
            (0, DistRpcResp::Ok(11, 22)),
            (4, DistRpcResp::Prewritten(100, Some(101), vec![1], vec![Bytes::from_static(b"k")])),
            (14, DistRpcResp::Registered(5, 9, false)),
            (22, DistRpcResp::PessimisticLocked(vec![Bytes::from_static(b"pk")])),
            (25, DistRpcResp::TableStats { approx_bytes: 4096, approx_entries: 12, sample_midpoint: Some(Datum::Int64(6)) }),
            (26, DistRpcResp::InputLocked(1, simpledb_common::DbError::WriteConflict("c".into()))),
            (27, DistRpcResp::CellTask(simpledb_sql::cell_task::CellTaskOutput::Rows {
                cols: vec![],
                rows: vec![vec![Datum::Int64(7)]],
                profile: Default::default(),
            })),
        ];
        for (expected_tag, resp) in resp_cases {
            let bytes = encode_fixint(&resp);
            assert_eq!(variant_tag(&bytes), expected_tag, "DistRpcResp variant tag drifted for {resp:?}");
            let decoded: DistRpcResp = bincode_decode_rpc(&bytes).unwrap();
            assert_eq!(encode_fixint(&decoded), bytes, "DistRpcResp roundtrip mismatch for tag {expected_tag}");
        }

        let read_op = DistReadOp::ScanPage(TableTarget::new("default", "default", "t"), Some(Bytes::from_static(b"c")), Some(vec![true, false]));
        let read_bytes = encode_fixint(&read_op);
        assert_eq!(variant_tag(&read_bytes), 7, "DistReadOp::ScanPage tag drifted");
        let _: DistReadOp = bincode_decode_rpc(&read_bytes).unwrap();

        let write_op = DistWriteOp::SqlStatements(vec![("UPDATE t SET v = 1 WHERE id = 1".into(), vec![])]);
        let write_bytes = encode_fixint(&write_op);
        assert_eq!(variant_tag(&write_bytes), 0, "DistWriteOp::SqlStatements tag drifted");
        let _: DistWriteOp = bincode_decode_rpc(&write_bytes).unwrap();
    }

    #[test]
    fn bug_t10b_copr_cacheable_tokenizer_blocks_volatile_and_locking_sql() {
        for bad in [
            "SELECT NOW () FROM t",
            "SELECT RAND () FROM t",
            "SELECT CURDATE() FROM t",
            "SELECT CURRENT_TIMESTAMP FROM t",
            "SELECT GET_LOCK ('k', 0) FROM t",
            "SELECT @@version FROM t",
            "SELECT id FROM t FOR  UPDATE",
            "SELECT id FROM t FOR\nSHARE",
            "SELECT id FROM t LOCK  IN  SHARE MODE",
        ] {
            assert!(!super::sql_is_copr_cacheable(bad), "expected non-cacheable: {bad}");
        }
        for ok in [
            "SELECT id, v FROM t WHERE note = 'NOW() FOR UPDATE @@x'",
            "SELECT grp, COUNT(*) FROM t GROUP BY grp",
        ] {
            assert!(super::sql_is_copr_cacheable(ok), "expected cacheable: {ok}");
        }
    }
}
