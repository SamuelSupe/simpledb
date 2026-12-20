use crate::diagnostics::DiagnosticsStore;
use dashmap::DashMap;
use parking_lot::Mutex;
use simpledb_catalog::TenantRegistry;
use simpledb_common::cgroup::{ProcessResourceSnapshot, process_resources};
use simpledb_common::observability::{LatencyHistogram, MetricType, PromWriter};
use simpledb_common::{DEFAULT_TENANT_SLUG, NodeRole};
use simpledb_sql::SqlEngine;
use simpledb_storage::StorageMetricsSnapshot;
use simpledb_txn::LockManager;
use std::fmt::Write;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicU64, AtomicUsize, Ordering},
};
use std::time::{Duration, Instant};

const MAX_PROMETHEUS_TENANTS: usize = 500;
const METRIC_SHARDS: usize = 16;
static NEXT_METRIC_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! { static TLS_METRIC_SHARD: usize = NEXT_METRIC_SHARD.fetch_add(1, Ordering::Relaxed) & 15; }

#[repr(align(64))]
#[derive(Default)]
struct TenantMetricShard {
    queries_total: AtomicU64,
    writes_total: AtomicU64,
    rate_limited_total: AtomicU64,
    rows_returned_total: AtomicU64,
    latency_us_sum: AtomicU64,
}

struct TenantMetrics([TenantMetricShard; METRIC_SHARDS]);
impl Default for TenantMetrics {
    fn default() -> Self {
        Self(std::array::from_fn(|_| TenantMetricShard::default()))
    }
}
impl TenantMetrics {
    #[inline]
    fn shard(&self) -> &TenantMetricShard {
        &self.0[TLS_METRIC_SHARD.with(|&s| s)]
    }
    fn sum(&self, f: impl Fn(&TenantMetricShard) -> &AtomicU64) -> u64 {
        self.0.iter().map(|s| f(s).load(Ordering::Relaxed)).sum()
    }
}

pub struct ServerMetrics {
    started_at: Instant,
    default_tenant: Arc<TenantMetrics>,
    per_tenant: DashMap<String, Arc<TenantMetrics>>,
    http_in_flight: Arc<AtomicU64>,
    http_requests: DashMap<(&'static str, &'static str, &'static str), AtomicU64>,
    http_duration: DashMap<&'static str, LatencyHistogram>,
    sql_duration: [LatencyHistogram; 3], // 0: read, 1: write, 2: ddl
    errors: DashMap<&'static str, AtomicU64>,
}

/// RAII guard for in-flight HTTP request gauge (safe across cancellations/panics).
pub struct HttpInFlightGuard(Arc<AtomicU64>);
impl Drop for HttpInFlightGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

pub fn normalize_http_route(path: &str) -> &'static str {
    match path {
        "/v1/query" => "/v1/query",
        "/v1/query/batch" => "/v1/query/batch",
        "/v1/query/stream" => "/v1/query/stream",
        "/v1/execute" => "/v1/execute",
        "/v1/prepare" => "/v1/prepare",
        "/v1/schema" => "/v1/schema",
        "/v1/sessions" => "/v1/sessions",
        "/v1/tx/begin" => "/v1/tx/begin",
        "/v1/tx/commit" => "/v1/tx/commit",
        "/v1/tx/rollback" => "/v1/tx/rollback",
        "/v1/tx/batch" => "/v1/tx/batch",
        "/v1/health" | "/health" => "/v1/health",
        "/v1/ready" | "/ready" => "/v1/ready",
        "/v1/metrics" | "/metrics" => "/v1/metrics",
        "/v1/identity" => "/v1/identity",
        "/v1/recovery/lookup" => "/v1/recovery/lookup",
        "/v1/auth/me" => "/v1/auth/me",
        "/v1/auth/oidc/config" => "/v1/auth/oidc/config",
        "/v1/dump/sessions" => "/v1/dump/sessions",
        "/v1/openapi.json" => "/v1/openapi.json",
        "/v1/docs" => "/v1/docs",
        "/v1/admin/tenants" => "/v1/admin/tenants",
        "/v1/admin/compact" => "/v1/admin/compact",
        "/v1/admin/jobs/indexes" => "/v1/admin/jobs/indexes",
        "/v1/admin/pitr/clone" => "/v1/admin/pitr/clone",
        "/v1/admin/cluster/status" => "/v1/admin/cluster/status",
        "/v1/admin/cluster/overview" => "/v1/admin/cluster/overview",
        _ if path.starts_with("/v1/prepare/") => "/v1/prepare/:stmt_id",
        _ if path.starts_with("/v1/sessions/") => "/v1/sessions/:id",
        _ if path.starts_with("/v1/tx/status/") => "/v1/tx/status/:tx_id",
        _ if path.starts_with("/v1/dump/sessions/") => "/v1/dump/sessions/:id",
        _ if path.starts_with("/v1/admin/tenants/") => "/v1/admin/tenants/:slug",
        _ if path.starts_with("/v1/admin/diagnostics/") => "/v1/admin/diagnostics",
        _ if path == "/ui" || path.starts_with("/ui/") => "/ui",
        _ => "/other",
    }
}

fn normalize_http_method(m: &str) -> &'static str {
    match m {
        "GET" => "GET",
        "POST" => "POST",
        "PUT" => "PUT",
        "PATCH" => "PATCH",
        "DELETE" => "DELETE",
        "HEAD" => "HEAD",
        "OPTIONS" => "OPTIONS",
        _ => "OTHER",
    }
}

fn status_class(code: u16) -> &'static str {
    match code {
        200..=299 => "2xx",
        300..=399 => "3xx",
        400..=499 => "4xx",
        500..=599 => "5xx",
        _ => "other",
    }
}

fn cached_process_resources() -> ProcessResourceSnapshot {
    static CACHE: OnceLock<Mutex<Option<(Instant, ProcessResourceSnapshot)>>> = OnceLock::new();
    let mut g = CACHE.get_or_init(|| Mutex::new(None)).lock();
    if let Some((at, snap)) = *g
        && at.elapsed() < Duration::from_secs(2)
    {
        return snap;
    }
    let snap = process_resources();
    *g = Some((Instant::now(), snap));
    snap
}

impl ServerMetrics {
    pub fn new(_role: NodeRole) -> Arc<Self> {
        Arc::new(Self {
            started_at: Instant::now(),
            default_tenant: Arc::new(TenantMetrics::default()),
            per_tenant: DashMap::new(),
            http_in_flight: Arc::new(AtomicU64::new(0)),
            http_requests: DashMap::new(),
            http_duration: DashMap::new(),
            sql_duration: [
                LatencyHistogram::new_sql(),
                LatencyHistogram::new_sql(),
                LatencyHistogram::new_sql(),
            ],
            errors: DashMap::new(),
        })
    }

    #[inline]
    fn with_shard(&self, slug: &str, f: impl FnOnce(&TenantMetricShard)) {
        if slug == DEFAULT_TENANT_SLUG {
            f(self.default_tenant.shard());
        } else if let Some(hit) = self.per_tenant.get(slug) {
            f(hit.value().shard());
        } else {
            let e = self
                .per_tenant
                .entry(slug.into())
                .or_insert_with(|| Arc::new(TenantMetrics::default()));
            f(e.value().shard());
        }
    }

    pub fn record_query(&self, slug: &str, is_write: bool, rows: u64, latency_us: u64) {
        self.with_shard(slug, |s| {
            s.queries_total.fetch_add(1, Ordering::Relaxed);
            if is_write {
                s.writes_total.fetch_add(1, Ordering::Relaxed);
            }
            if rows > 0 {
                s.rows_returned_total.fetch_add(rows, Ordering::Relaxed);
            }
            s.latency_us_sum.fetch_add(latency_us, Ordering::Relaxed);
        });
    }

    /// Record SQL execution latency into the read(0)/write(1)/ddl(2) Prometheus histogram.
    #[inline]
    pub fn record_sql_duration(&self, kind_idx: usize, latency_us: u64) {
        self.sql_duration[kind_idx.min(2)].observe_us(latency_us);
    }

    #[inline]
    pub fn record_error(&self, category: &'static str) {
        if let Some(hit) = self.errors.get(category) {
            hit.value().fetch_add(1, Ordering::Relaxed);
        } else {
            self.errors
                .entry(category)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
    }

    #[inline]
    pub fn inc_http_in_flight(&self) -> HttpInFlightGuard {
        self.http_in_flight.fetch_add(1, Ordering::Relaxed);
        HttpInFlightGuard(self.http_in_flight.clone())
    }

    #[inline]
    pub fn record_http_request(&self, route: &'static str, method: &str, status: u16, duration_us: u64) {
        let key = (route, normalize_http_method(method), status_class(status));
        if let Some(hit) = self.http_requests.get(&key) {
            hit.value().fetch_add(1, Ordering::Relaxed);
        } else {
            self.http_requests
                .entry(key)
                .or_insert_with(|| AtomicU64::new(0))
                .fetch_add(1, Ordering::Relaxed);
        }
        if let Some(h) = self.http_duration.get(route) {
            h.value().observe_us(duration_us);
        } else {
            let h = self
                .http_duration
                .entry(route)
                .or_insert_with(LatencyHistogram::new_sql);
            h.value().observe_us(duration_us);
        }
    }

    pub fn record_rate_limited(&self, slug: &str) {
        self.with_shard(slug, |s| {
            s.rate_limited_total.fetch_add(1, Ordering::Relaxed);
        });
    }

    pub fn remove_tenant(&self, slug: &str) {
        if slug != DEFAULT_TENANT_SLUG {
            self.per_tenant.remove(slug);
        }
    }

    pub fn prune_tenants<S: std::borrow::Borrow<str> + Eq + std::hash::Hash>(
        &self,
        live: &std::collections::HashSet<S>,
    ) {
        self.per_tenant
            .retain(|slug, _| slug == DEFAULT_TENANT_SLUG || live.contains(slug.as_str()));
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn render_prometheus(
        &self,
        r: NodeRole,
        s: &StorageMetricsSnapshot,
        active_txns: usize,
        tenants: &TenantRegistry,
        locks: &LockManager,
        diag: &DiagnosticsStore,
        sql: &SqlEngine,
    ) -> String {
        let mut pw = PromWriter::with_capacity(8192);
        self.write_prometheus(&mut pw, r, s, active_txns, tenants, locks, diag, sql)
            .await;
        pw.finish()
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn write_prometheus(
        &self,
        pw: &mut PromWriter,
        r: NodeRole,
        s: &StorageMetricsSnapshot,
        active_txns: usize,
        tenants: &TenantRegistry,
        locks: &LockManager,
        diag: &DiagnosticsStore,
        sql: &SqlEngine,
    ) {
        let role_str = r.to_string();
        let rl = [("role", role_str.as_str())];

        // Build info & uptime
        pw.write_u64(
            "simpledb_build_info",
            MetricType::Gauge,
            "SimpleDB build version and node role metadata.",
            &[("version", env!("CARGO_PKG_VERSION")), ("role", role_str.as_str())],
            1,
        );
        pw.write_u64(
            "simpledb_uptime_seconds",
            MetricType::Gauge,
            "Seconds since SimpleDB server metrics initialized.",
            &rl,
            self.started_at.elapsed().as_secs(),
        );

        let wc = &s.wal_commit;
        let pend = sql.storage().lock_table().map_or(0, |l| l.len() as u64);

        // Storage, LSN & WAL group-commit metrics (preserving all legacy names & role label)
        let gauges: &[(&'static str, &str, u64)] = &[
            ("simpledb_visible_lsn", "Latest visible MVCC LSN.", s.visible_lsn),
            ("simpledb_dist_pending_locks", "Pending distributed Percolator MVCC locks.", pend),
            ("simpledb_dist_gc_safepoint", "Global distributed GC safepoint timestamp.", sql.storage().global_gc_safepoint()),
            ("simpledb_durable_lsn", "Latest durable committed LSN.", s.durable_lsn),
            ("simpledb_writer_epoch", "Current primary writer fencing epoch.", s.writer_epoch),
            ("simpledb_manifest_id", "Current LSM manifest generation ID.", s.manifest_id),
            ("simpledb_readable_lsn", "Latest readable snapshot LSN.", s.readable_lsn),
            ("simpledb_wal_pending_transactions", "Transactions queued in WAL commit pipeline.", wc.pending_transactions),
            ("simpledb_wal_pending_bytes", "Bytes queued in WAL commit pipeline.", wc.pending_bytes),
            ("simpledb_wal_pending_snapshot_batches", "Pending WAL snapshot batches.", wc.pending_snapshot_batches),
            ("simpledb_wal_pending_snapshot_oldest_ms", "Age in ms of oldest pending WAL snapshot batch.", wc.pending_snapshot_oldest_ms),
            ("simpledb_wal_archive_remaining", "Remaining WAL batches awaiting archival.", wc.archive_remaining),
            ("simpledb_wal_archive_inflight_bytes", "In-flight WAL archive upload bytes.", wc.archive_inflight_bytes),
            ("simpledb_wal_proposal_inflight_bytes", "In-flight WAL proposal bytes.", wc.proposal_inflight_bytes),
            ("simpledb_wal_background_io_isolated", "Whether background compaction I/O is isolated (0/1).", wc.background_io_isolated),
            ("simpledb_compaction_io_pct", "Compaction I/O pressure percentage (0-100).", wc.compaction_io_pct),
            ("simpledb_wal_oldest_pending_us", "Age in microseconds of oldest pending WAL transaction.", wc.oldest_pending_us),
            ("simpledb_wal_quorum_confirm_count", "Quorum confirmation sample count.", wc.quorum_confirm_count),
            ("simpledb_wal_quorum_confirm_ewma_us", "EWMA quorum confirmation latency in microseconds.", wc.quorum_confirm_ewma_us),
            ("simpledb_active_txns", "Current active interactive transactions.", active_txns as u64),
            ("simpledb_active_sessions", "Current active SQL sessions.", sql.active_session_count() as u64),
            ("simpledb_held_locks", "Current held row/table lock keys.", locks.held_entry_count() as u64),
            ("simpledb_active_memtable_bytes", "Active MemTable resident bytes.", s.active_memtable_bytes as u64),
            ("simpledb_l0_sst_count", "Number of L0 SST files.", s.l0_sst_count as u64),
            ("simpledb_l1_sst_count", "Number of L1 SST files.", s.l1_sst_count as u64),
            ("simpledb_l2_plus_sst_count", "Number of L2+ SST files.", s.l2_plus_sst_count as u64),
            ("simpledb_block_cache_l2_resident_bytes", "Local NVMe/disk L2 slab block cache resident bytes.", sql.storage().cache_l2_resident_bytes()),
        ];
        for &(name, help, val) in gauges {
            pw.write_u64(name, MetricType::Gauge, help, &rl, val);
        }

        let (plan_entries, plan_hits, plan_misses) = sql.plan_cache_stats();
        pw.write_u64("simpledb_plan_cache_entries", MetricType::Gauge, "Cached SQL parse/plan entries.", &rl, plan_entries);

        let counters: &[(&'static str, &str, u64)] = &[
            ("simpledb_wal_proposal_attempts_total", "Total WAL proposal attempts.", wc.proposal_attempts_total),
            ("simpledb_wal_proposal_retries_total", "Total WAL proposal retries.", wc.proposal_retries_total),
            ("simpledb_wal_confirmation_probes_total", "Total WAL confirmation probes.", wc.confirmation_probes_total),
            ("simpledb_wal_confirmation_resolved_total", "Total WAL confirmation probes resolved.", wc.confirmation_resolved_total),
            ("simpledb_wal_proposal_unknown_total", "Total WAL proposals with unknown outcome.", wc.proposal_unknown_total),
            ("simpledb_wal_pending_fallback_total", "Total WAL pending fallback executions.", wc.pending_fallback_total),
            ("simpledb_wal_archive_batches_total", "Total WAL archive batches published.", wc.archive_batches_total),
            ("simpledb_wal_archive_publish_us_total", "Cumulative WAL archive publish microseconds.", wc.archive_publish_us_total),
            ("simpledb_wal_archive_slot_wait_us_total", "Cumulative WAL archive slot wait microseconds.", wc.archive_slot_wait_us_total),
            ("simpledb_wal_archive_uploaded_bytes_total", "Total WAL archive bytes uploaded.", wc.archive_uploaded_bytes_total),
            ("simpledb_wal_recovery_bytes_total", "Total WAL recovery bytes read.", wc.recovery_bytes_total),
            ("simpledb_wal_recovery_slot_wait_us_total", "Cumulative WAL recovery slot wait microseconds.", wc.recovery_slot_wait_us_total),
            ("simpledb_wal_archive_admission_waits_total", "Total WAL archive admission waits.", wc.archive_admission_waits_total),
            ("simpledb_wal_overlap_batches_total", "Total overlapped WAL batches.", wc.overlap_batches_total),
            ("simpledb_wal_overlap_extra_txns_total", "Total extra transactions absorbed by overlapped WAL batches.", wc.overlap_extra_txns_total),
            ("simpledb_wal_previous_batch_wait_us_total", "Cumulative wait on previous WAL batch in microseconds.", wc.previous_batch_wait_us_total),
            ("simpledb_wal_collect_budget_us_total", "Cumulative WAL collect window budget microseconds.", wc.collect_budget_us_total),
            ("simpledb_wal_collect_elapsed_us_total", "Cumulative WAL collect elapsed microseconds.", wc.collect_elapsed_us_total),
            ("simpledb_wal_collect_windows_total", "Total WAL collect windows.", wc.collect_windows_total),
            ("simpledb_wal_collect_extra_txns_total", "Total extra transactions collected during wait window.", wc.collect_extra_txns_total),
            ("simpledb_wal_collect_empty_total", "Total empty WAL collect windows.", wc.collect_empty_total),
            ("simpledb_wal_collect_overshoot_us_total", "Cumulative WAL collect overshoot microseconds.", wc.collect_overshoot_us_total),
            ("simpledb_wal_confirm_over_100ms_total", "Total WAL confirmations exceeding 100ms.", wc.confirm_over_100ms_total),
            ("simpledb_wal_proposal_elapsed_us_total", "Cumulative WAL proposal elapsed microseconds.", wc.proposal_elapsed_us_total),
            ("simpledb_wal_confirmation_elapsed_us_total", "Cumulative WAL confirmation elapsed microseconds.", wc.confirmation_elapsed_us_total),
            ("simpledb_wal_proposal_slow_total", "Total slow WAL proposals.", wc.proposal_slow_total),
            ("simpledb_wal_lease_admission_waits_total", "Total WAL lease admission waits.", wc.lease_admission_waits_total),
            ("simpledb_wal_admission_rejected_total", "Total WAL admission rejections.", wc.rejected_total),
            ("simpledb_wal_admission_rejected_oldest_age_total", "Total WAL admission rejections due to oldest pending age.", wc.rejected_oldest_age_total),
            ("simpledb_wal_queue_us_total", "Cumulative WAL queue wait microseconds.", wc.queue_us_total),
            ("simpledb_wal_encode_us_total", "Cumulative WAL encode microseconds.", wc.encode_us_total),
            ("simpledb_wal_persist_us_total", "Cumulative WAL persistence microseconds.", wc.persist_us_total),
            ("simpledb_wal_persisted_batches_total", "Total WAL batches persisted.", wc.persisted_batches_total),
            ("simpledb_wal_voter_collect_total", "Total WAL voter collect passes.", wc.voter_collect_total),
            ("simpledb_wal_voter_collect_us_total", "Cumulative WAL voter collect microseconds.", wc.voter_collect_us_total),
            ("simpledb_wal_sync_confirmed_total", "Total synchronously confirmed WAL commits.", wc.sync_confirmed_total),
            ("simpledb_wal_durability_waits_total", "Total WAL durability wait operations.", wc.durability_waits_total),
            ("simpledb_wal_durability_wait_us_total", "Cumulative WAL durability wait microseconds.", wc.durability_wait_us_total),
            ("simpledb_wal_prestage_hits_total", "Total WAL prestage hits.", wc.prestage_hits_total),
            ("simpledb_wal_prestage_fallbacks_total", "Total WAL prestage fallbacks.", wc.prestage_fallbacks_total),
            ("simpledb_wal_quorum_confirm_us_total", "Cumulative WAL quorum confirmation microseconds.", wc.quorum_confirm_us_total),
            ("simpledb_wal_post_quorum_publish_us_total", "Cumulative WAL post-quorum publish microseconds.", wc.post_quorum_publish_us_total),
            ("simpledb_wal_pipelined_batches_total", "Total pipelined WAL batches.", wc.pipelined_batches_total),
            ("simpledb_compaction_io_throttle_active_total", "Total compaction I/O throttle activations.", wc.io_throttle_active_total),
            ("simpledb_deadlocks_total", "Total detected lock deadlocks.", locks.deadlocks_total()),
            ("simpledb_slow_queries_total", "Total recorded slow queries.", diag.slow_queries_total()),
            ("simpledb_auth_failures_total", "Total denied authentication/authorization events.", diag.auth_failures_total()),
            ("simpledb_audit_exported_total", "Total audit events exported to configured sinks.", diag.audit_exported_total()),
            ("simpledb_audit_dropped_total", "Total audit events dropped before or during export.", diag.audit_dropped_total()),
            ("simpledb_group_commit_batches_total", "Total storage group commit batches.", s.group_commit_batches),
            ("simpledb_group_commit_txns_total", "Total storage group commit transactions.", s.group_commit_txns),
            ("simpledb_replica_pushed_wal_total", "Total WAL segments applied via replica push.", s.pushed_wal_applied),
            ("simpledb_object_store_gets_total", "Total object store GET operations.", s.object_store.gets),
            ("simpledb_object_store_range_gets_total", "Total object store Range-GET operations.", s.object_store.range_gets),
            ("simpledb_object_store_puts_total", "Total object store PUT and conditional PUT operations.", s.object_store.puts + s.object_store.conditional_puts),
            ("simpledb_object_store_deletes_total", "Total object store DELETE operations.", s.object_store.deletes),
            ("simpledb_object_store_bytes_read_total", "Total bytes read from object store.", s.object_store.bytes_read),
            ("simpledb_object_store_bytes_written_total", "Total bytes written to object store.", s.object_store.bytes_written),
            ("simpledb_block_cache_hits_l1_total", "Total L1 in-memory block cache hits.", s.cache.block_hits_l1),
            ("simpledb_block_cache_hits_l2_total", "Total L2 local disk block cache hits.", s.cache.block_hits_l2),
            ("simpledb_block_cache_misses_total", "Total block cache misses.", s.cache.block_misses),
            ("simpledb_block_cache_meta_hits_total", "Total SST footer/metadata cache hits.", s.cache.meta_hits),
            ("simpledb_block_cache_meta_misses_total", "Total SST footer/metadata cache misses.", s.cache.meta_misses),
            ("simpledb_plan_cache_hits_total", "Total SQL parse/plan cache hits.", plan_hits),
            ("simpledb_plan_cache_misses_total", "Total SQL parse/plan cache misses.", plan_misses),
            ("simpledb_scan_range_total", "Total LSM range scans executed.", s.scan_amp.range_scans_total),
            ("simpledb_scan_internal_keys_total", "Total internal MVCC keys visited during scans.", s.scan_amp.internal_keys_visited),
            ("simpledb_scan_mvcc_versions_skipped_total", "Total obsolete MVCC versions skipped during scans.", s.scan_amp.mvcc_versions_skipped),
            ("simpledb_scan_visible_rows_total", "Total visible rows emitted by LSM scans.", s.scan_amp.visible_rows_emitted),
            ("simpledb_scan_seek_jumps_total", "Total LSM seek-to-next-key jumps.", s.scan_amp.seek_jumps_total),
            ("simpledb_scan_seek_blocks_skipped_total", "Total SST blocks skipped by seek jumps.", s.scan_amp.seek_blocks_skipped),
        ];
        for &(name, help, val) in counters {
            pw.write_u64(name, MetricType::Counter, help, &rl, val);
        }

        // Object store error counters & latency histograms
        if let Some(ext) = sql.storage().object_store_ext_metrics() {
            for (op, errs, hist) in [
                ("get", ext.get_errors, &ext.get_duration),
                ("put", ext.put_errors, &ext.put_duration),
                ("delete", ext.delete_errors, &ext.delete_duration),
            ] {
                pw.write_u64(
                    "simpledb_object_store_errors_total",
                    MetricType::Counter,
                    "Total object store operation errors by operation type.",
                    &[("role", role_str.as_str()), ("op", op)],
                    errs,
                );
                if hist.count > 0 {
                    pw.write_histogram(
                        "simpledb_object_store_op_duration_seconds",
                        "Object store operation latency distribution in seconds.",
                        &[("role", role_str.as_str()), ("op", op)],
                        hist,
                    );
                }
            }
        }

        // HTTP RED metrics
        pw.write_u64(
            "simpledb_http_requests_in_flight",
            MetricType::Gauge,
            "Current number of in-flight HTTP requests.",
            &rl,
            self.http_in_flight.load(Ordering::Relaxed),
        );
        let mut req_rows: Vec<_> = self
            .http_requests
            .iter()
            .map(|e| (*e.key(), e.value().load(Ordering::Relaxed)))
            .collect();
        req_rows.sort_unstable_by_key(|(k, _)| *k);
        for ((route, method, sc), cnt) in req_rows {
            pw.write_u64(
                "simpledb_http_requests_total",
                MetricType::Counter,
                "Total HTTP requests by normalized route, method, and status class.",
                &[
                    ("role", role_str.as_str()),
                    ("route", route),
                    ("method", method),
                    ("status_class", sc),
                ],
                cnt,
            );
        }
        let mut dur_routes: Vec<_> = self
            .http_duration
            .iter()
            .map(|e| (*e.key(), e.value().snapshot()))
            .collect();
        dur_routes.sort_unstable_by_key(|(r, _)| *r);
        for (route, snap) in dur_routes {
            if snap.count > 0 {
                pw.write_histogram(
                    "simpledb_http_request_duration_seconds",
                    "HTTP request latency distribution in seconds by normalized route.",
                    &[("role", role_str.as_str()), ("route", route)],
                    &snap,
                );
            }
        }

        // SQL duration histograms (read / write / ddl)
        for (idx, kind) in [(0usize, "read"), (1, "write"), (2, "ddl")] {
            let snap = self.sql_duration[idx].snapshot();
            if snap.count > 0 {
                pw.write_histogram(
                    "simpledb_sql_query_duration_seconds",
                    "SQL statement execution latency distribution in seconds by statement kind.",
                    &[("role", role_str.as_str()), ("kind", kind)],
                    &snap,
                );
            }
        }

        // Categorized database errors
        let mut err_rows: Vec<_> = self
            .errors
            .iter()
            .map(|e| (*e.key(), e.value().load(Ordering::Relaxed)))
            .collect();
        err_rows.sort_unstable_by_key(|(k, _)| *k);
        for (cat, cnt) in err_rows {
            pw.write_u64(
                "simpledb_errors_total",
                MetricType::Counter,
                "Total database errors grouped by low-cardinality error category.",
                &[("role", role_str.as_str()), ("category", cat)],
                cnt,
            );
        }

        // Global Memory Arbiter USE metrics
        if let Some(gb) = sql.global_mem_budget() {
            let m = gb.snapshot();
            pw.write_u64(
                "simpledb_memory_cgroup_detected",
                MetricType::Gauge,
                "Whether cgroup memory limit was auto-detected (0/1).",
                &rl,
                u64::from(m.cgroup_detected),
            );
            for (pool, val) in [
                ("total", m.total_budget_bytes),
                ("block_cache", m.block_cache_budget_bytes),
                ("memtable", m.memtable_budget_bytes),
                ("sql_qos", m.sql_qos_budget_bytes),
            ] {
                pw.write_u64(
                    "simpledb_memory_budget_bytes",
                    MetricType::Gauge,
                    "Configured memory arbiter budget in bytes by pool.",
                    &[("role", role_str.as_str()), ("pool", pool)],
                    val,
                );
            }
            for (pool, val) in [
                ("memtable", m.memtable_in_use_bytes),
                ("replica_memtable", m.replica_memtable_in_use_bytes),
                ("sql_qos", m.sql_qos_in_use_bytes),
            ] {
                pw.write_u64(
                    "simpledb_memory_in_use_bytes",
                    MetricType::Gauge,
                    "Current memory arbiter usage in bytes by pool.",
                    &[("role", role_str.as_str()), ("pool", pool)],
                    val,
                );
            }
        }

        // Process & cgroup USE metrics (cached 2s)
        let proc_res = cached_process_resources();
        if let Some(rss) = proc_res.rss_bytes {
            pw.write_u64(
                "simpledb_process_resident_memory_bytes",
                MetricType::Gauge,
                "Process resident set size (VmRSS) in bytes.",
                &rl,
                rss,
            );
        }
        if let Some(cg_mem) = proc_res.cgroup_memory_current_bytes {
            pw.write_u64(
                "simpledb_cgroup_memory_current_bytes",
                MetricType::Gauge,
                "Current cgroup memory usage in bytes.",
                &rl,
                cg_mem,
            );
        }
        if let Some(fds) = proc_res.open_fds {
            pw.write_u64(
                "simpledb_process_open_fds",
                MetricType::Gauge,
                "Number of open file descriptors.",
                &rl,
                fds,
            );
        }
        if let Some(max_fds) = proc_res.max_fds {
            pw.write_u64(
                "simpledb_process_max_fds",
                MetricType::Gauge,
                "Soft limit of open file descriptors.",
                &rl,
                max_fds,
            );
        }
        if let Some(cpu_us) = proc_res.cpu_usage_us {
            pw.write_f64(
                "simpledb_process_cpu_usage_seconds_total",
                MetricType::Counter,
                "Cumulative cgroup CPU usage in seconds.",
                &rl,
                cpu_us as f64 / 1_000_000.0,
            );
        }
        if let Some(cores) = proc_res.cpu_quota_cores {
            pw.write_f64(
                "simpledb_process_cpu_quota_cores",
                MetricType::Gauge,
                "Effective cgroup CPU quota in cores.",
                &rl,
                cores,
            );
        }

        // Per-tenant metrics (preserving exact legacy names & cardinality guard)
        let all_tenants = tenants.list_tenants_arc().await.ok();
        if let Some(ref all) = all_tenants
            && !all.is_empty()
        {
            let live: std::collections::HashSet<&str> = all.iter().map(|t| t.slug.as_str()).collect();
            self.prune_tenants(&live);
        }

        let emit_t = |pw: &mut PromWriter, slug: &str, m: &TenantMetrics| {
            let lbls = [("role", role_str.as_str()), ("tenant", slug)];
            pw.write_u64("simpledb_tenant_queries_total", MetricType::Counter, "Total queries executed per tenant.", &lbls, m.sum(|s| &s.queries_total));
            pw.write_u64("simpledb_tenant_writes_total", MetricType::Counter, "Total write queries executed per tenant.", &lbls, m.sum(|s| &s.writes_total));
            pw.write_u64("simpledb_tenant_rate_limited_total", MetricType::Counter, "Total rate-limited requests per tenant.", &lbls, m.sum(|s| &s.rate_limited_total));
            pw.write_u64("simpledb_tenant_rows_returned_total", MetricType::Counter, "Total result rows returned per tenant.", &lbls, m.sum(|s| &s.rows_returned_total));
            pw.write_u64("simpledb_tenant_latency_us_sum", MetricType::Counter, "Cumulative query latency in microseconds per tenant.", &lbls, m.sum(|s| &s.latency_us_sum));
        };

        let (mut em_q, mut om_q, mut om_s) = (1usize, 0usize, 0usize);
        emit_t(pw, DEFAULT_TENANT_SLUG, &self.default_tenant);
        for e in self.per_tenant.iter() {
            if e.key() == DEFAULT_TENANT_SLUG {
                continue;
            }
            if em_q >= MAX_PROMETHEUS_TENANTS {
                om_q += 1;
                continue;
            }
            em_q += 1;
            emit_t(pw, e.key(), e.value());
        }
        if let Some(all) = all_tenants {
            let sb = sql.storage().all_tenant_storage_bytes();
            for t in all.iter().take(MAX_PROMETHEUS_TENANTS) {
                let (b, mem, sl) = (
                    sb.get(&t.tenant_id).copied().unwrap_or(0),
                    sql.tenant_memory_in_use(t.tenant_id),
                    t.slug.as_str(),
                );
                let lbls = [("role", role_str.as_str()), ("tenant", sl)];
                pw.write_u64("simpledb_tenant_approx_storage_bytes", MetricType::Gauge, "Approximate storage usage in bytes per tenant.", &lbls, b);
                pw.write_u64("simpledb_tenant_memory_bytes_in_use", MetricType::Gauge, "Active SQL working memory in bytes per tenant.", &lbls, mem);
            }
            om_s = all.len().saturating_sub(MAX_PROMETHEUS_TENANTS);
        }
        let omitted = om_q.max(om_s);
        if omitted > 0 {
            pw.write_u64(
                "simpledb_tenants_omitted_from_metrics",
                MetricType::Gauge,
                "Number of tenants omitted from per-tenant metrics due to cardinality cap.",
                &rl,
                omitted as u64,
            );
        }
    }
}

pub fn append_copr_cache_metrics_pw(
    pw: &mut PromWriter,
    r: NodeRole,
    c: crate::internal_dist::CoprCacheSnapshot,
) {
    let role_str = r.to_string();
    let rl = [("role", role_str.as_str())];
    pw.write_u64("simpledb_copr_cache_hits_total", MetricType::Counter, "Total coprocessor cache hits.", &rl, c.hits);
    pw.write_u64("simpledb_copr_cache_misses_total", MetricType::Counter, "Total coprocessor cache misses.", &rl, c.misses);
    pw.write_u64("simpledb_copr_cache_inserts_total", MetricType::Counter, "Total coprocessor cache inserts.", &rl, c.inserts);
    pw.write_u64("simpledb_copr_cache_coalesced_total", MetricType::Counter, "Total coprocessor cache single-flight coalesced requests.", &rl, c.coalesced);
    pw.write_u64("simpledb_copr_cache_weighted_bytes", MetricType::Gauge, "Current coprocessor cache weighted memory bytes.", &rl, c.weighted_bytes);
}

pub fn append_copr_cache_metrics(
    out: &mut String,
    r: NodeRole,
    c: crate::internal_dist::CoprCacheSnapshot,
) {
    let mut pw = PromWriter::with_capacity(512);
    append_copr_cache_metrics_pw(&mut pw, r, c);
    let _ = write!(out, "{}", pw.finish());
}

pub fn append_otel_and_runtime_metrics(
    pw: &mut PromWriter,
    r: NodeRole,
    otel_exported: u64,
    otel_dropped: u64,
    active_queries: usize,
) {
    let role_str = r.to_string();
    let rl = [("role", role_str.as_str())];
    pw.write_u64("simpledb_otel_spans_exported_total", MetricType::Counter, "Total OpenTelemetry spans exported.", &rl, otel_exported);
    pw.write_u64("simpledb_otel_spans_dropped_total", MetricType::Counter, "Total OpenTelemetry spans dropped due to backpressure or export failure.", &rl, otel_dropped);
    pw.write_u64("simpledb_active_queries", MetricType::Gauge, "Current number of actively executing SQL queries.", &rl, active_queries as u64);
}

/// Export full Native Multi-Raft node, Raft group, journal sync, TSO, pipeline, LSM/compaction,
/// S3 archive/DR, copy recovery, and internal RPC metrics to Prometheus with cardinality protection.
pub fn append_native_cluster_metrics(
    pw: &mut PromWriter,
    cluster: &crate::native::Cluster,
    max_groups: usize,
) {
    let info = cluster.info();
    let rpc = cluster.rpc_metrics();
    let node_str = info.node.to_string();
    let cluster_uuid = info.identity.cluster_uuid.to_string();
    let gen_str = info.identity.generation.to_string();
    let mode_str = format!("{:?}", cluster.spec.dr.mode).to_ascii_lowercase();
    let nl = [("node_id", node_str.as_str())];

    pw.write_u64(
        "simpledb_native_node_info",
        MetricType::Gauge,
        "Native Multi-Raft node identity and disaster recovery mode.",
        &[
            ("node_id", node_str.as_str()),
            ("cluster_uuid", cluster_uuid.as_str()),
            ("generation", gen_str.as_str()),
            ("mode", mode_str.as_str()),
        ],
        1,
    );
    pw.write_u64("simpledb_native_sql_ready", MetricType::Gauge, "Whether this Native node SQL listener is ready to serve requests (0/1).", &nl, u64::from(info.sql_ready));
    pw.write_u64("simpledb_native_meta_initialized", MetricType::Gauge, "Whether the Meta Raft directory has been initialized (0/1).", &nl, u64::from(info.meta_initialized));
    pw.write_u64("simpledb_native_topology_revision", MetricType::Gauge, "Latest observed cluster topology directory revision.", &nl, info.revision);
    pw.write_u64("simpledb_native_restoring_groups", MetricType::Gauge, "Number of Raft groups currently restoring from snapshot.", &nl, info.restoring.len() as u64);
    pw.write_u64("simpledb_native_mount_errors", MetricType::Gauge, "Number of local Raft group mount errors.", &nl, info.mount_errors.len() as u64);
    pw.write_u64("simpledb_native_scheduler_blocked", MetricType::Gauge, "Whether placement/membership scheduler is currently blocked (0/1).", &nl, u64::from(info.scheduler_blocked.is_some()));
    pw.write_u64("simpledb_native_disk_available_bytes", MetricType::Gauge, "Available disk bytes on the local Native store volume.", &nl, info.available);
    pw.write_u64("simpledb_native_disk_total_bytes", MetricType::Gauge, "Total disk capacity in bytes of the local Native store volume.", &nl, info.disk);
    pw.write_u64("simpledb_native_read_replies_total", MetricType::Counter, "Total fast read-reply messages processed on this node.", &nl, info.read_replies);
    if let Some((cpu_us, cpu_mc)) = info.cpu {
        pw.write_f64("simpledb_native_cpu_usage_seconds_total", MetricType::Counter, "Cumulative cgroup CPU usage seconds reported by Native node.", &nl, cpu_us as f64 / 1_000_000.0);
        pw.write_f64("simpledb_native_cpu_quota_cores", MetricType::Gauge, "Effective CPU quota cores reported by Native node.", &nl, cpu_mc as f64 / 1000.0);
    }

    // Cluster-wide Raft summary across all local groups (always emitted)
    let mut leaders = 0u64;
    let mut faulted = 0u64;
    let mut max_apply_lag = 0u64;
    let mut max_follower_lag = 0u64;
    for g in &info.groups {
        if g.is_leader() {
            leaders += 1;
        }
        if g.fault.is_some() {
            faulted += 1;
        }
        max_apply_lag = max_apply_lag.max(g.committed.saturating_sub(g.applied));
        if g.is_leader() {
            for (&peer_id, &matched) in &g.matched {
                if peer_id != g.peer {
                    max_follower_lag = max_follower_lag.max(g.committed.saturating_sub(matched));
                }
            }
        }
    }
    pw.write_u64("simpledb_raft_groups_total", MetricType::Gauge, "Total Raft groups hosted on this node.", &nl, info.groups.len() as u64);
    pw.write_u64("simpledb_raft_leader_groups", MetricType::Gauge, "Number of Raft groups where this node is currently leader.", &nl, leaders);
    pw.write_u64("simpledb_raft_faulted_groups", MetricType::Gauge, "Number of local Raft groups in faulted/quarantined state.", &nl, faulted);
    pw.write_u64("simpledb_raft_max_apply_lag", MetricType::Gauge, "Maximum (committed - applied) Raft index lag across local groups.", &nl, max_apply_lag);
    pw.write_u64("simpledb_raft_max_follower_lag", MetricType::Gauge, "Maximum follower match-index lag across local leader groups.", &nl, max_follower_lag);

    // Per-group Raft metrics with cardinality cap (prioritizing faulted / highest-lag groups if over limit)
    let cap = max_groups.max(1);
    let mut group_indices: Vec<usize> = (0..info.groups.len()).collect();
    if group_indices.len() > cap {
        group_indices.sort_by(|&a, &b| {
            let ga = &info.groups[a];
            let gb = &info.groups[b];
            let ka = (
                gb.fault.is_some(),
                gb.group == simpledb_common::native::META,
                gb.committed.saturating_sub(gb.applied),
            );
            let kb = (
                ga.fault.is_some(),
                ga.group == simpledb_common::native::META,
                ga.committed.saturating_sub(ga.applied),
            );
            ka.cmp(&kb).then_with(|| ga.group.cmp(&gb.group))
        });
        let omitted = group_indices.len() - cap;
        group_indices.truncate(cap);
        pw.write_u64(
            "simpledb_raft_groups_omitted_from_metrics",
            MetricType::Gauge,
            "Number of Raft groups omitted from per-group metrics due to cardinality cap.",
            &nl,
            omitted as u64,
        );
    }

    for idx in group_indices {
        let g = &info.groups[idx];
        let gstr = g.group.to_string();
        let kind = if g.group == simpledb_common::native::META { "meta" } else { "data" };
        let gl = [
            ("node_id", node_str.as_str()),
            ("group", gstr.as_str()),
            ("kind", kind),
        ];
        let apply_lag = g.committed.saturating_sub(g.applied);
        let follower_lag = if g.is_leader() {
            g.matched
                .iter()
                .filter(|&(pid, _)| *pid != g.peer)
                .map(|(_, &m)| g.committed.saturating_sub(m))
                .max()
                .unwrap_or(0)
        } else {
            0
        };
        let max_ack_ms = g.last_ack_ms.values().copied().max().unwrap_or(0);
        let c = &g.counters;

        pw.write_u64("simpledb_raft_is_leader", MetricType::Gauge, "Whether this node is the Raft leader for the group (0/1).", &gl, u64::from(g.is_leader()));
        pw.write_u64("simpledb_raft_serving", MetricType::Gauge, "Whether this Raft replica is eligible to serve requests (0/1).", &gl, u64::from(g.serving));
        pw.write_u64("simpledb_raft_term", MetricType::Gauge, "Current Raft term of the group.", &gl, g.term);
        pw.write_u64("simpledb_raft_faulted", MetricType::Gauge, "Whether this Raft replica is faulted/quarantined (0/1).", &gl, u64::from(g.fault.is_some()));
        pw.write_u64("simpledb_raft_voters", MetricType::Gauge, "Voter count in the Raft group.", &gl, g.voters.len() as u64);
        pw.write_u64("simpledb_raft_learners", MetricType::Gauge, "Learner count in the Raft group.", &gl, g.learners.len() as u64);
        pw.write_u64("simpledb_raft_committed_index", MetricType::Gauge, "Latest committed Raft log index.", &gl, g.committed);
        pw.write_u64("simpledb_raft_applied_index", MetricType::Gauge, "Latest applied Raft log index.", &gl, g.applied);
        pw.write_u64("simpledb_raft_apply_lag", MetricType::Gauge, "Unapplied committed Raft entries (committed - applied).", &gl, apply_lag);
        pw.write_u64("simpledb_raft_stable_index", MetricType::Gauge, "Latest durably persisted Raft log index.", &gl, g.stable);
        pw.write_u64("simpledb_raft_snapshot_index", MetricType::Gauge, "Latest compacted Raft snapshot index.", &gl, g.snapshot);
        pw.write_u64("simpledb_raft_group_max_follower_lag", MetricType::Gauge, "Maximum follower replication lag on this leader group.", &gl, follower_lag);
        pw.write_u64("simpledb_raft_max_peer_ack_age_ms", MetricType::Gauge, "Age in ms since the stalest peer acknowledged heartbeat/append.", &gl, max_ack_ms);
        pw.write_u64("simpledb_raft_proposals_total", MetricType::Counter, "Total Raft proposals submitted to this group.", &gl, c.proposals);
        pw.write_u64("simpledb_raft_proposal_bytes_total", MetricType::Counter, "Total Raft proposal payload bytes.", &gl, c.proposal_bytes);
        pw.write_u64("simpledb_raft_read_requests_total", MetricType::Counter, "Total Raft ReadIndex requests handled.", &gl, c.read_requests);
        pw.write_u64("simpledb_raft_read_rounds_total", MetricType::Counter, "Total batched Raft ReadIndex rounds.", &gl, c.read_rounds);
        pw.write_u64("simpledb_raft_applied_commands_total", MetricType::Counter, "Total commands applied to the state machine.", &gl, c.applied_commands);
        pw.write_u64("simpledb_raft_peak_pending", MetricType::Gauge, "Peak pending Raft proposals observed since startup.", &gl, c.peak_pending);
        pw.write_f64("simpledb_raft_barrier_seconds_total", MetricType::Counter, "Cumulative Raft ReadIndex barrier wait seconds.", &gl, c.barrier_us as f64 / 1_000_000.0);
        pw.write_f64("simpledb_raft_apply_seconds_total", MetricType::Counter, "Cumulative Raft state-machine apply seconds.", &gl, c.apply_us as f64 / 1_000_000.0);
        pw.write_f64("simpledb_raft_quorum_advance_seconds_total", MetricType::Counter, "Cumulative Raft quorum commit advancement seconds.", &gl, c.quorum_advance_us as f64 / 1_000_000.0);
    }

    // Journal Sync Lanes (meta & data)
    for (lane, stats_opt) in [("meta", info.meta_sync), ("data", info.data_sync)] {
        if let Some(st) = stats_opt {
            let ll = [("node_id", node_str.as_str()), ("lane", lane)];
            pw.write_u64("simpledb_journal_sync_requests_total", MetricType::Counter, "Total Raft journal sync requests.", &ll, st.requests);
            pw.write_u64("simpledb_journal_sync_flushes_total", MetricType::Counter, "Total Raft journal fsync flushes.", &ll, st.flushes);
            pw.write_u64("simpledb_journal_sync_merged_flushes_total", MetricType::Counter, "Total group-committed merged journal flushes.", &ll, st.merged_flushes);
            pw.write_u64("simpledb_journal_sync_peak_batch", MetricType::Gauge, "Peak group-commit batch size in journal sync lane.", &ll, st.peak_batch);
            pw.write_u64("simpledb_journal_sync_bytes_total", MetricType::Counter, "Total bytes written by journal sync lane.", &ll, st.bytes);
            pw.write_f64("simpledb_journal_sync_wait_seconds_total", MetricType::Counter, "Cumulative journal sync queue wait seconds.", &ll, st.wait_us as f64 / 1_000_000.0);
            pw.write_f64("simpledb_journal_sync_duration_seconds_total", MetricType::Counter, "Cumulative journal fsync I/O seconds.", &ll, st.sync_us as f64 / 1_000_000.0);
            pw.write_u64("simpledb_journal_sync_failures_total", MetricType::Counter, "Total journal sync I/O failures.", &ll, st.failures);
        }
    }

    // TSO / Clock Sequencer
    let ck = &info.clock;
    pw.write_u64("simpledb_tso_batches_total", MetricType::Counter, "Total TSO sequencer batches.", &nl, ck.batches);
    pw.write_u64("simpledb_tso_requests_total", MetricType::Counter, "Total TSO timestamp allocation requests.", &nl, ck.requests);
    pw.write_u64("simpledb_tso_proposals_total", MetricType::Counter, "Total TSO Meta-Raft window allocation proposals.", &nl, ck.proposals);
    pw.write_f64("simpledb_tso_queue_seconds_total", MetricType::Counter, "Cumulative TSO queue wait seconds.", &nl, ck.queue_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_tso_wait_seconds_total", MetricType::Counter, "Cumulative TSO allocation wait seconds.", &nl, ck.wait_us as f64 / 1_000_000.0);
    pw.write_u64("simpledb_tso_refresh_requested_total", MetricType::Counter, "Total post-commit snapshot refreshes requested.", &nl, ck.refresh_requested);
    pw.write_u64("simpledb_tso_refresh_skipped_total", MetricType::Counter, "Total post-commit snapshot refreshes skipped (lazy optimization).", &nl, ck.refresh_skipped);
    pw.write_u64("simpledb_tso_seal_signals_total", MetricType::Counter, "Total DR seal notification signals received.", &nl, ck.seal_signals);
    pw.write_u64("simpledb_tso_seal_timeouts_total", MetricType::Counter, "Total DR seal notification timeouts.", &nl, ck.seal_timeouts);
    pw.write_f64("simpledb_tso_seal_wait_seconds_total", MetricType::Counter, "Cumulative DR seal wait seconds.", &nl, ck.seal_wait_us as f64 / 1_000_000.0);

    // Aggregated Native Data Transaction Pipeline metrics
    let (
        mut tx_reqs,
        mut tx_starts,
        mut tx_decides,
        mut tx_aborted,
        mut tx_errors,
        mut tx_unknown,
        mut tx_waves,
        mut tx_queue_us,
        mut tx_val_us,
        mut tx_raft_us,
        mut tx_rb_us,
    ) = (0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64, 0u64);
    for m in info.pipelines.values() {
        tx_reqs = tx_reqs.saturating_add(m.requests);
        tx_starts = tx_starts.saturating_add(m.starts);
        tx_decides = tx_decides.saturating_add(m.decides);
        tx_aborted = tx_aborted.saturating_add(m.aborted);
        tx_errors = tx_errors.saturating_add(m.errors);
        tx_unknown = tx_unknown.saturating_add(m.unknown);
        tx_waves = tx_waves.saturating_add(m.waves);
        tx_queue_us = tx_queue_us.saturating_add(m.queue_us);
        tx_val_us = tx_val_us.saturating_add(m.validate_us);
        tx_raft_us = tx_raft_us.saturating_add(m.raft_us);
        tx_rb_us = tx_rb_us.saturating_add(m.read_barrier_us);
    }
    pw.write_u64("simpledb_native_tx_requests_total", MetricType::Counter, "Total Native data pipeline transaction step requests.", &nl, tx_reqs);
    pw.write_u64("simpledb_native_tx_starts_total", MetricType::Counter, "Total Native transaction prewrite starts.", &nl, tx_starts);
    pw.write_u64("simpledb_native_tx_decides_total", MetricType::Counter, "Total Native transaction decisions.", &nl, tx_decides);
    pw.write_u64("simpledb_native_tx_aborted_total", MetricType::Counter, "Total Native transactions aborted.", &nl, tx_aborted);
    pw.write_u64("simpledb_native_tx_errors_total", MetricType::Counter, "Total Native transaction pipeline errors.", &nl, tx_errors);
    pw.write_u64("simpledb_native_tx_unknown_total", MetricType::Counter, "Total Native transactions with unknown commit outcome.", &nl, tx_unknown);
    pw.write_u64("simpledb_native_tx_waves_total", MetricType::Counter, "Total pipelined disjoint transaction waves.", &nl, tx_waves);
    pw.write_f64("simpledb_native_tx_queue_seconds_total", MetricType::Counter, "Cumulative Native transaction queue wait seconds.", &nl, tx_queue_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_native_tx_validate_seconds_total", MetricType::Counter, "Cumulative Native transaction validation seconds.", &nl, tx_val_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_native_tx_raft_seconds_total", MetricType::Counter, "Cumulative Native transaction Raft propose/apply seconds.", &nl, tx_raft_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_native_read_barrier_seconds_total", MetricType::Counter, "Cumulative Native read barrier seconds.", &nl, tx_rb_us as f64 / 1_000_000.0);

    // Per-group LSM & Compaction metrics (bounded by cap, prioritizing failing/pending/high-L0 groups)
    let mut comp_installed_sum = 0u64;
    let mut comp_failed_sum = 0u64;
    let mut comp_pending_cnt = 0u64;
    let mut lsm_entries = Vec::with_capacity(info.lsm.len());
    for (&gid, st) in &info.lsm {
        comp_installed_sum = comp_installed_sum.saturating_add(st.installed);
        comp_failed_sum = comp_failed_sum.saturating_add(st.failed);
        if st.pending {
            comp_pending_cnt += 1;
        }
        lsm_entries.push((gid, st));
    }
    if lsm_entries.len() > cap {
        lsm_entries.sort_by(|&(ga, sa), &(gb, sb)| {
            let ka = (sb.failed > 0, sb.pending, sb.l0, sb.retired_bytes);
            let kb = (sa.failed > 0, sa.pending, sa.l0, sa.retired_bytes);
            ka.cmp(&kb).then_with(|| ga.cmp(&gb))
        });
        lsm_entries.truncate(cap);
    }
    for (gid, st) in lsm_entries {
        let gstr = gid.to_string();
        let gl = [("node_id", node_str.as_str()), ("group", gstr.as_str())];
        pw.write_u64("simpledb_native_lsm_l0_sst_count", MetricType::Gauge, "L0 SST count per Native data group.", &gl, st.l0 as u64);
        pw.write_u64("simpledb_native_lsm_live_bytes", MetricType::Gauge, "Live SST bytes per Native data group.", &gl, st.live_bytes);
        pw.write_u64("simpledb_native_lsm_memtable_bytes", MetricType::Gauge, "Resident MemTable bytes per Native data group.", &gl, st.memtable_bytes);
        pw.write_u64("simpledb_native_lsm_retired_bytes", MetricType::Gauge, "Retired SST bytes awaiting GC per Native data group.", &gl, st.retired_bytes);
        pw.write_u64("simpledb_native_compaction_pending", MetricType::Gauge, "Whether compaction is pending for this Native group (0/1).", &gl, u64::from(st.pending));
        pw.write_u64("simpledb_native_compaction_installed_total", MetricType::Counter, "Total compactions installed per Native data group.", &gl, st.installed);
        pw.write_u64("simpledb_native_compaction_failed_total", MetricType::Counter, "Total compactions failed per Native data group.", &gl, st.failed);
        pw.write_f64("simpledb_native_compaction_duration_seconds_total", MetricType::Counter, "Cumulative compaction merge seconds per Native group.", &gl, st.merges_us as f64 / 1_000_000.0);
    }
    pw.write_u64("simpledb_native_compaction_pending_groups", MetricType::Gauge, "Total Native data groups with pending compaction.", &nl, comp_pending_cnt);
    pw.write_u64("simpledb_native_compaction_installed_sum_total", MetricType::Counter, "Total compactions installed across all local Native groups.", &nl, comp_installed_sum);
    pw.write_u64("simpledb_native_compaction_failed_sum_total", MetricType::Counter, "Total compactions failed across all local Native groups.", &nl, comp_failed_sum);

    // DR Archive & Recovery Copy metrics
    let ar = &info.archive;
    pw.write_u64("simpledb_archive_staged_blocks_total", MetricType::Counter, "Total speculatively staged DR archive blocks.", &nl, ar.staged_blocks);
    pw.write_u64("simpledb_archive_staged_bytes_total", MetricType::Counter, "Total compressed bytes staged for DR archive.", &nl, ar.staged_bytes);
    pw.write_u64("simpledb_archive_reused_blocks_total", MetricType::Counter, "Total staged archive blocks reused at cut publish.", &nl, ar.reused_blocks);
    pw.write_u64("simpledb_archive_preupload_errors_total", MetricType::Counter, "Total DR archive speculative preupload errors.", &nl, ar.preupload_errors);
    pw.write_u64("simpledb_archive_sealed_rounds_total", MetricType::Counter, "Total DR archive rounds sealed.", &nl, ar.sealed_rounds);
    pw.write_f64("simpledb_archive_seal_seconds_total", MetricType::Counter, "Cumulative DR cut sealing seconds.", &nl, ar.seal_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_archive_upload_seconds_total", MetricType::Counter, "Cumulative DR archive upload seconds.", &nl, ar.upload_us as f64 / 1_000_000.0);
    pw.write_f64("simpledb_archive_publish_seconds_total", MetricType::Counter, "Cumulative DR HEAD publication seconds.", &nl, ar.publish_us as f64 / 1_000_000.0);
    pw.write_u64("simpledb_archive_shadow_safe_ts", MetricType::Gauge, "Latest shadow-verified DR safe timestamp.", &nl, ar.shadow_safe_ts);
    pw.write_u64("simpledb_archive_shadow_verified_total", MetricType::Counter, "Total shadow DR cut verifications completed.", &nl, ar.shadow_verified);
    pw.write_u64("simpledb_recovery_copy_bytes_total", MetricType::Counter, "Total bytes paced through Raft snapshot/catchup copy budget.", &nl, info.copy.bytes);
    pw.write_f64("simpledb_recovery_copy_queued_seconds_total", MetricType::Counter, "Cumulative seconds queued on Raft recovery copy rate limiter.", &nl, info.copy.queued_us as f64 / 1_000_000.0);

    // Internal Native RPC permits, counters & latency histogram
    pw.write_u64("simpledb_native_rpc_oltp_permits_available", MetricType::Gauge, "Available internal Native OLTP RPC concurrency permits.", &nl, rpc.oltp_permits_available as u64);
    pw.write_u64("simpledb_native_rpc_olap_permits_available", MetricType::Gauge, "Available internal Native OLAP RPC concurrency permits.", &nl, rpc.olap_permits_available as u64);
    pw.write_u64("simpledb_native_rpc_calls_total", MetricType::Counter, "Total internal Native cluster RPCs executed.", &nl, rpc.calls_total);
    pw.write_u64("simpledb_native_rpc_errors_total", MetricType::Counter, "Total internal Native cluster RPC errors.", &nl, rpc.errors_total);
    pw.write_u64("simpledb_native_rpc_redirects_total", MetricType::Counter, "Total internal Native cluster RPC leader redirects.", &nl, rpc.redirects_total);
    pw.write_u64("simpledb_native_rpc_busy_rejects_total", MetricType::Counter, "Total internal Native cluster RPC busy-permit rejections.", &nl, rpc.busy_rejects_total);
    if rpc.duration.count > 0 {
        pw.write_histogram(
            "simpledb_native_rpc_duration_seconds",
            "Internal Native cluster RPC execution latency distribution in seconds.",
            &nl,
            &rpc.duration,
        );
    }
}
