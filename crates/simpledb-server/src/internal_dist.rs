//! Coprocessor cache and binary (`bincode`) compute wire types for Native Multi-Raft execution.
pub mod native;
use bincode::Options as _;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use simpledb_catalog::TableSchema;
use simpledb_common::{ColumnMeta, DbError, DbResult, Lsn, Row, TableId, TenantId};
use simpledb_sql::{PartialAggBatch, PartialAggPlan, cell_task, dist_cell};
use simpledb_storage::{PercolatorMutation, StorageEngine};
use std::sync::{Arc, atomic::{AtomicU64, Ordering}};
use std::time::Duration;

const DEFAULT_COPR_CACHE_BYTES: u64 = 32 << 20;
const MAX_COPR_ENTRY_BYTES: usize = 2 << 20;
pub const MAX_DIST_RPC_BYTES: u64 = 64 * 1024 * 1024;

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
    shard_instance_id: u64,
    op_tag: u8,
    sql_mode_flags: u32,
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
    _dep_lsn: Lsn,
}

/// Bounded per-node coprocessor result cache (PartialAgg & deterministic read-only CellTask scans).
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
            .support_invalidation_closures()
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

    pub fn invalidate_tenant(&self, tid: TenantId) {
        let _ = self.cache.invalidate_entries_if(move |k, _| k.tenant_id == tid);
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
        if let Some(lt) = eng.lock_table() {
            lt.observe_ts(rts);
            std::sync::atomic::fence(Ordering::SeqCst);
            if lt.has_any_lock(tid, tbl) { return None; }
        }
        let st = eng.table_write_state(tid, tbl);
        // Fail closed if table writes were recorded without a valid commit timestamp watermark
        // (`st.0 > 0 && st.1 == 0`), which otherwise treats `rts >= 0` as true for lagging
        // snapshots `rts < commit_ts` and poisons subsequent live reads with torn aggregates.
        if st.0 > 0 && st.1 == 0 {
            return None;
        }
        // After a cold restart / SST load (`st.0 == 0`), `table_write_state` has no record of
        // pre-restart writes up to `eng.visible_lsn()`; require `rts >= visible_lsn` so
        // historical time-travel scans cannot poison `wgen == 0` for newer live reads.
        let min_safe_ts = if st.0 == 0 {
            st.1.max(eng.visible_lsn())
        } else {
            st.1
        };
        (rts >= min_safe_ts).then_some(st)
    }

    #[inline]
    fn try_hit(&self, key: &CoprCacheKey, rts: u64) -> Option<CachedCoprEntry> {
        let entry = self.cache.get(key)?;
        if rts < entry.min_valid_read_ts { return None; }
        self.hits.fetch_add(1, Ordering::Relaxed);
        Some(entry)
    }

    #[allow(clippy::too_many_arguments, clippy::result_large_err)]
    async fn begin_cached_lookup<'a>(
        &'a self,
        eng: &dyn StorageEngine,
        tid: TenantId,
        tbl: TableId,
        rts: u64,
        key: CoprCacheKey,
        gen_b: u64,
        ep_b: u64,
    ) -> Result<CachedCoprEntry, (CoprCacheKey, u64, u64, Option<InflightGuard<'a>>)> {
        if let Some(hit) = self.try_hit(&key, rts) { return Ok(hit); }
        if let Some(wait_n) = self.inflight.get(&key).map(|v| v.value().clone()) {
            let fut = wait_n.notified();
            tokio::pin!(fut);
            fut.as_mut().enable();
            if self.inflight.get(&key).is_some_and(|v| Arc::ptr_eq(v.value(), &wait_n)) {
                let _ = tokio::time::timeout(Duration::from_secs(5), fut).await;
            }
            self.coalesced.fetch_add(1, Ordering::Relaxed);
            if let Some((gen_c, _, ep_c)) = Self::dekker_probe(eng, tid, tbl, rts)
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
        Err((key, gen_b, ep_b, guard))
    }

    fn finish_cached_insert(
        &self,
        eng: &dyn StorageEngine,
        tid: TenantId,
        tbl: TableId,
        rts: u64,
        ctx: (CoprCacheKey, u64, u64, Option<InflightGuard<'_>>),
        wire_ok: &Bytes,
    ) -> bool {
        let (key, gen_b, ep_b, _guard) = ctx;
        if wire_ok.len() <= MAX_COPR_ENTRY_BYTES
            && let Some((gen_a, _, ep_a)) = Self::dekker_probe(eng, tid, tbl, rts)
            && gen_a == gen_b && ep_a == ep_b
        {
            self.cache.insert(key, CachedCoprEntry { wire_ok: wire_ok.clone(), min_valid_read_ts: rts, _dep_lsn: eng.visible_lsn() });
            self.inserts.fetch_add(1, Ordering::Relaxed);
            return true;
        }
        false
    }

    /// Native-mode coprocessor cache lookup + singleflight coalescing keyed directly on
    /// pre-serialized `request_bytes` and caching the final LZ4-compressed wire `Bytes`.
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
        if self.enabled && cacheable && request_bytes.len() <= (64 << 10)
            && let Some((gen_b, _, ep_b)) = Self::dekker_probe(eng.as_ref(), tid, sch.table_id, rts)
        {
            let key = CoprCacheKey {
                shard_instance_id: eng.storage_instance_id(),
                op_tag,
                sql_mode_flags: simpledb_sql::session::sql_mode_flags(),
                tenant_id: tid, table_id: sch.table_id,
                schema_version: sch.schema_version,
                partition_epoch: sch.partition.as_ref().map_or(0, |p| p.epoch),
                table_write_gen: gen_b, global_epoch: ep_b,
                payload: request_bytes.clone(),
            };
            match self.begin_cached_lookup(eng.as_ref(), tid, sch.table_id, rts, key, gen_b, ep_b).await {
                Ok(entry) => return Ok(entry.wire_ok),
                Err(ctx) => cache_ctx = Some(ctx),
            }
        }
        let wire = compute().await?;
        if let Some(ctx) = cache_ctx {
            self.finish_cached_insert(eng.as_ref(), tid, sch.table_id, rts, ctx, &wire);
        }
        Ok(wire)
    }
}

/// Zero-allocation ASCII SQL token scanner rejecting locking reads, session variables (`@@`),
/// executable conditional comments (`/*!`), and non-deterministic / side-effecting SQL functions
/// regardless of whitespace or SQL comments (`/*...*/`, `--`, `#`) before `(`.
fn sql_is_copr_cacheable(sql: &str) -> bool {
    let bytes = sql.as_bytes();
    let (mut i, n) = (0usize, bytes.len());
    let is_id = |b: u8| b.is_ascii_alphanumeric() || b == b'_';
    let skip_ws_and_comments = |mut pos: usize| -> Option<usize> {
        while pos < n {
            if bytes[pos].is_ascii_whitespace() {
                pos += 1;
            } else if bytes[pos] == b'/' && pos + 1 < n && bytes[pos + 1] == b'*' {
                if pos + 2 < n && bytes[pos + 2] == b'!' { return None; }
                pos += 2;
                let mut closed = false;
                while pos + 1 < n {
                    if bytes[pos] == b'*' && bytes[pos + 1] == b'/' { pos += 2; closed = true; break; }
                    pos += 1;
                }
                if !closed { pos = n; }
            } else if bytes[pos] == b'-' && pos + 1 < n && bytes[pos + 1] == b'-' {
                pos += 2;
                while pos < n && bytes[pos] != b'\n' { pos += 1; }
            } else if bytes[pos] == b'#' {
                pos += 1;
                while pos < n && bytes[pos] != b'\n' { pos += 1; }
            } else {
                break;
            }
        }
        Some(pos)
    };
    let mut prev1_buf: Vec<u8> = Vec::new();
    let mut prev2_buf: Vec<u8> = Vec::new();
    let check_ident_tok = |tok: &[u8], after_pos: usize, prev1: &[u8], prev2: &[u8]| -> bool {
        let Some(j) = skip_ws_and_comments(after_pos) else { return false; };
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
        true
    };
    while i < n {
        match bytes[i] {
            b'\'' | b'"' => {
                let q = bytes[i];
                i += 1;
                while i < n {
                    if bytes[i] == b'\\' { i = (i + 2).min(n); continue; }
                    if bytes[i] == q {
                        i += 1;
                        if i < n && bytes[i] == q { i += 1; continue; }
                        break;
                    }
                    i += 1;
                }
                std::mem::swap(&mut prev2_buf, &mut prev1_buf);
                prev1_buf.clear();
            }
            b'`' => {
                i += 1;
                let mut unesc = Vec::new();
                let mut closed = false;
                while i < n {
                    if bytes[i] == b'`' {
                        i += 1;
                        if i < n && bytes[i] == b'`' {
                            unesc.push(b'`');
                            i += 1;
                            continue;
                        }
                        closed = true;
                        break;
                    }
                    unesc.push(bytes[i]);
                    i += 1;
                }
                if !closed || !check_ident_tok(&unesc, i, &prev1_buf, &prev2_buf) {
                    return false;
                }
                std::mem::swap(&mut prev2_buf, &mut prev1_buf);
                prev1_buf = unesc;
            }
            b'/' if i + 1 < n && bytes[i + 1] == b'*' => {
                let Some(next) = skip_ws_and_comments(i) else { return false; };
                i = next;
            }
            b'-' if i + 1 < n && bytes[i + 1] == b'-' => {
                let Some(next) = skip_ws_and_comments(i) else { return false; };
                i = next;
            }
            b'#' => {
                let Some(next) = skip_ws_and_comments(i) else { return false; };
                i = next;
            }
            b'@' if i + 1 < n && bytes[i + 1] == b'@' => return false,
            b if b.is_ascii_alphabetic() || b == b'_' => {
                let start = i;
                while i < n && is_id(bytes[i]) { i += 1; }
                let tok = &bytes[start..i];
                if !check_ident_tok(tok, i, &prev1_buf, &prev2_buf) {
                    return false;
                }
                std::mem::swap(&mut prev2_buf, &mut prev1_buf);
                prev1_buf.clear();
                prev1_buf.extend_from_slice(tok);
            }
            b if b.is_ascii_whitespace() => { i += 1; }
            _ => {
                i += 1;
                std::mem::swap(&mut prev2_buf, &mut prev1_buf);
                prev1_buf.clear();
            }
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
        CellStage::CompactIntDimExtract { .. } => false,
        CellStage::CompactIntBroadcastJoin { equi_pair_sql: (a, b), .. } => {
            !sql_is_copr_cacheable(a) || !sql_is_copr_cacheable(b)
        }
    })
}

pub fn bincode_decode_rpc<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    bincode::DefaultOptions::new().with_fixint_encoding().reject_trailing_bytes().with_limit(MAX_DIST_RPC_BYTES)
        .deserialize(raw).map_err(|e| DbError::SyntaxError(format!("bincode: {e}")))
}

pub mod wire {
    use super::*;
    dto! {
        pub struct TableTarget { pub tenant: String, pub db: String, pub table: String, pub stamp: Option<(TableId, u64, u64)> }
    }
    impl TableTarget {
        fns! {
            pub fn new(t: impl Into<String>, d: impl Into<String>, tbl: impl Into<String>) -> Self { Self { tenant: t.into(), db: d.into(), table: tbl.into(), stamp: None } }
        }
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[allow(clippy::type_complexity)]
    pub enum DistReadOp {
        PartialAgg(TableTarget, PartialAggPlan, Vec<PercolatorMutation>),
        JoinPage(TableTarget, Option<Bytes>, dist_cell::join::JoinScan),
        CellTask(TableTarget, Option<TableTarget>, cell_task::CellTaskSpec),
    }
    impl DistReadOp {
        pub fn is_lightweight_oltp(&self) -> bool {
            matches!(self, Self::CellTask(_, None, spec) if spec.is_lightweight_oltp())
        }
    }
    #[derive(Debug, Clone, Serialize, Deserialize)]
    #[allow(clippy::type_complexity, clippy::large_enum_variant)]
    pub enum DistRpcResp {
        PartialAgg(PartialAggBatch),
        Rows(Vec<ColumnMeta>, Vec<Row>),
        UnpartTable(TableSchema, Vec<ColumnMeta>, Vec<Row>),
        RowPage(Vec<Row>, Option<Bytes>),
        CellTask(cell_task::CellTaskOutput),
    }
}

#[cfg(test)]
mod tests {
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
            "SELECT RAND/*comment*/() FROM t",
            "SELECT NOW--line\n() FROM t",
            "SELECT USER#hash\n() FROM t",
            "SELECT id FROM t FOR /*c*/ UPDATE",
            "SELECT /*!50000 RAND() */ FROM t",
            "SELECT `RAND`() FROM t",
            "SELECT `NOW` () FROM t",
            "SELECT `CURRENT_TIMESTAMP` FROM t",
            "SELECT id FROM t FOR `UPDATE`",
            "SELECT `unclosed FROM t",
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

    #[tokio::test]
    async fn bug_copr1_dekker_probe_blocks_missing_cts_and_cold_historical_poisoning() {
        use super::*;
        use simpledb_catalog::{ColumnDef, TableSchema};
        use simpledb_common::{Collation, DataType};
        use simpledb_storage::{StorageEngine, StorageMetricsSnapshot};
        use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

        struct StubEngine {
            instance_id: u64,
            vis_lsn: AtomicU64,
            wgen: AtomicU64,
            max_cts: AtomicU64,
        }
        #[async_trait::async_trait]
        impl StorageEngine for StubEngine {
            fn visible_lsn(&self) -> Lsn { self.vis_lsn.load(Ordering::Acquire) }
            fn writer_epoch(&self) -> u64 { 1 }
            fn is_read_only(&self) -> bool { false }
            fn cluster_meta_epoch(&self) -> u64 { 1 }
            fn catalog_meta_epoch(&self) -> u64 { 1 }
            fn catalog_meta_lsn(&self) -> Lsn { 1 }
            async fn get_raw_with_ts(&self, _: &[u8], _: Lsn) -> DbResult<Option<(Lsn, Bytes)>> { Ok(None) }
            async fn get_latest_commit_ts(&self, _: &[u8], _: Lsn) -> DbResult<Option<Lsn>> { Ok(None) }
            async fn scan_raw(&self, _: &[u8], _: &[u8], _: Lsn) -> DbResult<Vec<(Bytes, Bytes)>> { Ok(Vec::new()) }
            async fn scan_changes_since(&self, _: &[u8], _: &[u8], _: Lsn, _: Lsn) -> DbResult<Vec<(Bytes, Option<Bytes>)>> { Ok(Vec::new()) }
            async fn scan_changes_since_page(&self, _: &[u8], _: &[u8], _: Lsn, _: Lsn, _: usize, _: usize) -> DbResult<(Vec<(Bytes, Option<Bytes>)>, bool)> { Ok((Vec::new(), false)) }
            async fn wait_for_lsn(&self, _: Lsn, _: Duration) -> DbResult<Lsn> { Ok(self.visible_lsn()) }
            fn metrics_snapshot(&self) -> StorageMetricsSnapshot { StorageMetricsSnapshot::default() }
            fn storage_instance_id(&self) -> u64 { self.instance_id }
            fn table_write_state(&self, _: TenantId, _: TableId) -> (u64, u64, u64) {
                (self.wgen.load(Ordering::Acquire), self.max_cts.load(Ordering::Acquire), 0)
            }
        }

        let cache = CellCoprCache::new(None);
        let schema = TableSchema {
            default_collation: Collation::Utf8mb4Bin,
            table_id: 7,
            db_id: 1,
            name: "accounts".into(),
            columns: vec![ColumnDef {
                col_id: 1,
                name: "id".into(),
                data_type: DataType::BigInt,
                declared_type: None,
                nullable: false,
                default_expr_sql: None,
                on_update_precision: None,
                auto_increment: false,
                generated: None,
                collation: Collation::Utf8mb4Bin,
                comment: None,
            }],
            primary_key: vec!["id".into()],
            has_implicit_rowid: false,
            indexes: Vec::new(),
            foreign_keys: Vec::new(),
            check_constraints: Vec::new(),
            has_inbound_fks: false,
            has_triggers: false,
            next_col_id: 2,
            next_index_id: 1,
            blob_inline_threshold_bytes: 1024,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        };
        let req = Bytes::from_static(b"partial-agg-sum-balance");

        // Case A (BUG-COPR-1a): Native write bumped wgen=5 but left max_cts=0.
        // Lagging reader (rts=195) MUST NOT cache pre-commit value and poison live reader (rts=205)!
        let stub_a = Arc::new(StubEngine {
            instance_id: 101,
            vis_lsn: AtomicU64::new(200),
            wgen: AtomicU64::new(5),
            max_cts: AtomicU64::new(0),
        });
        let eng_a: Arc<dyn StorageEngine> = stub_a.clone();
        let calls_a = Arc::new(AtomicUsize::new(0));
        let r_old = cache
            .exec_cached_native(&eng_a, 1, &schema, 195, 11, true, &req, || {
                let c = calls_a.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"old-599993"))
                }
            })
            .await
            .unwrap();
        assert_eq!(r_old, Bytes::from_static(b"old-599993"));
        let r_new = cache
            .exec_cached_native(&eng_a, 1, &schema, 205, 11, true, &req, || {
                let c = calls_a.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"new-600000"))
                }
            })
            .await
            .unwrap();
        assert_eq!(
            r_new,
            Bytes::from_static(b"new-600000"),
            "BUG-COPR-1a: missing max_cts allowed lagging reader to poison live aggregate!"
        );
        assert_eq!(calls_a.load(Ordering::SeqCst), 2);

        // Case B (BUG-COPR-1b): Cold restart (`wgen == 0, max_cts == 0, vis_lsn == 200`).
        // Historical read (`rts = 150 < 200`) MUST NOT poison live read (`rts = 250`),
        // while live reads (`rts = 250`, then `rts = 260`) MUST cache and hit!
        let stub_b = Arc::new(StubEngine {
            instance_id: 102,
            vis_lsn: AtomicU64::new(200),
            wgen: AtomicU64::new(0),
            max_cts: AtomicU64::new(0),
        });
        let eng_b: Arc<dyn StorageEngine> = stub_b.clone();
        let calls_b = Arc::new(AtomicUsize::new(0));
        let h_read = cache
            .exec_cached_native(&eng_b, 1, &schema, 150, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"hist-150"))
                }
            })
            .await
            .unwrap();
        assert_eq!(h_read, Bytes::from_static(b"hist-150"));
        let live1 = cache
            .exec_cached_native(&eng_b, 1, &schema, 250, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"live-250"))
                }
            })
            .await
            .unwrap();
        assert_eq!(
            live1,
            Bytes::from_static(b"live-250"),
            "BUG-COPR-1b: cold-restart historical read poisoned wgen=0 live cache!"
        );
        let live2 = cache
            .exec_cached_native(&eng_b, 1, &schema, 260, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"should-hit-cache"))
                }
            })
            .await
            .unwrap();
        assert_eq!(live2, Bytes::from_static(b"live-250"));
        assert_eq!(calls_b.load(Ordering::SeqCst), 2, "live2 should hit cache");

        // Case C: Valid watermark (`wgen == 6, max_cts == 300`): lagging `rts=295` bypasses
        // cache, while `rts=305` and `rts=310` cache and hit cleanly!
        stub_b.vis_lsn.store(300, Ordering::Release);
        stub_b.wgen.store(6, Ordering::Release);
        stub_b.max_cts.store(300, Ordering::Release);
        let lag = cache
            .exec_cached_native(&eng_b, 1, &schema, 295, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"lag-295"))
                }
            })
            .await
            .unwrap();
        assert_eq!(lag, Bytes::from_static(b"lag-295"));
        let post1 = cache
            .exec_cached_native(&eng_b, 1, &schema, 305, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"post-305"))
                }
            })
            .await
            .unwrap();
        assert_eq!(post1, Bytes::from_static(b"post-305"));
        let post2 = cache
            .exec_cached_native(&eng_b, 1, &schema, 310, 11, true, &req, || {
                let c = calls_b.clone();
                async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(Bytes::from_static(b"should-hit-post"))
                }
            })
            .await
            .unwrap();
        assert_eq!(post2, Bytes::from_static(b"post-305"));
        assert_eq!(calls_b.load(Ordering::SeqCst), 4);
    }
}
