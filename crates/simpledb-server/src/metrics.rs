use crate::diagnostics::DiagnosticsStore;
use dashmap::DashMap;
use simpledb_catalog::TenantRegistry;
use simpledb_common::{DEFAULT_TENANT_SLUG, NodeRole};
use simpledb_sql::SqlEngine;
use simpledb_storage::StorageMetricsSnapshot;
use simpledb_txn::LockManager;
use std::fmt::Write;
use std::sync::{Arc, atomic::{AtomicU64, AtomicUsize, Ordering}};
const MAX_PROMETHEUS_TENANTS: usize = 500;
const METRIC_SHARDS: usize = 16;
static NEXT_METRIC_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! { static TLS_METRIC_SHARD: usize = NEXT_METRIC_SHARD.fetch_add(1, Ordering::Relaxed) & 15; }
structs! {
    #[repr(align(64))] #[derive(Default)]
    struct TenantMetricShard { queries_total: AtomicU64, writes_total: AtomicU64, rate_limited_total: AtomicU64, rows_returned_total: AtomicU64, latency_us_sum: AtomicU64 }
    pub struct ServerMetrics { default_tenant: Arc<TenantMetrics>, per_tenant: DashMap<String, Arc<TenantMetrics>> }
}
struct TenantMetrics([TenantMetricShard; METRIC_SHARDS]);
impl Default for TenantMetrics { fns! { fn default() -> Self { Self(std::array::from_fn(|_| TenantMetricShard::default())) } } }
impl TenantMetrics {
    fns! {
        #[inline] fn shard(&self) -> &TenantMetricShard { &self.0[TLS_METRIC_SHARD.with(|&s| s)] }
        fn sum(&self, f: impl Fn(&TenantMetricShard) -> &AtomicU64) -> u64 { self.0.iter().map(|s| f(s).load(Ordering::Relaxed)).sum() }
    }
}
macro_rules! emit_g { ($out:ident, $r:expr, $($k:literal => $v:expr),* $(,)?) => { $(let _ = writeln!($out, "{}{{role=\"{}\"}} {}", $k, $r, $v);)* }; }
impl ServerMetrics {
    fns! {
        pub fn new(_role: NodeRole) -> Arc<Self> { Arc::new(Self { default_tenant: Arc::new(TenantMetrics::default()), per_tenant: DashMap::new() }) }
        #[inline] fn with_shard(&self, slug: &str, f: impl FnOnce(&TenantMetricShard)) {
            if slug == DEFAULT_TENANT_SLUG { f(self.default_tenant.shard()); }
            else if let Some(hit) = self.per_tenant.get(slug) { f(hit.value().shard()); }
            else { let e = self.per_tenant.entry(slug.into()).or_insert_with(|| Arc::new(TenantMetrics::default())); f(e.value().shard()); }
        }
        pub fn record_query(&self, slug: &str, is_write: bool, rows: u64, latency_us: u64) {
            self.with_shard(slug, |s| {
                s.queries_total.fetch_add(1, Ordering::Relaxed); if is_write { s.writes_total.fetch_add(1, Ordering::Relaxed); }
                if rows > 0 { s.rows_returned_total.fetch_add(rows, Ordering::Relaxed); }
                s.latency_us_sum.fetch_add(latency_us, Ordering::Relaxed);
            });
        }
        pub fn record_rate_limited(&self, slug: &str) { self.with_shard(slug, |s| { s.rate_limited_total.fetch_add(1, Ordering::Relaxed); }); }
        pub fn remove_tenant(&self, slug: &str) { if slug != DEFAULT_TENANT_SLUG { self.per_tenant.remove(slug); } }
    }
    pub fn prune_tenants<S: std::borrow::Borrow<str> + Eq + std::hash::Hash>(&self, live: &std::collections::HashSet<S>) { self.per_tenant.retain(|slug, _| slug == DEFAULT_TENANT_SLUG || live.contains(slug.as_str())); }
    afns! {
        #[allow(clippy::too_many_arguments)]
        pub async fn render_prometheus(&self, r: NodeRole, s: &StorageMetricsSnapshot, active_txns: usize, tenants: &TenantRegistry, locks: &LockManager, diag: &DiagnosticsStore, sql: &SqlEngine) -> String {
            let mut out = String::with_capacity(2048); let _ = writeln!(out, "# TYPE simpledb_visible_lsn gauge");
            let (wc, pend) = (&s.wal_commit, sql.storage().lock_table().map_or(0, |l| l.len() as u64)); emit_g! { out, r,
                "simpledb_visible_lsn" => s.visible_lsn, "simpledb_dist_pending_locks" => pend,
                "simpledb_dist_gc_safepoint" => sql.storage().global_gc_safepoint(), "simpledb_durable_lsn" => s.durable_lsn,
                "simpledb_writer_epoch" => s.writer_epoch, "simpledb_manifest_id" => s.manifest_id, "simpledb_readable_lsn" => s.readable_lsn,
                "simpledb_wal_pending_transactions" => wc.pending_transactions, "simpledb_wal_pending_bytes" => wc.pending_bytes,
                "simpledb_wal_proposal_attempts_total" => wc.proposal_attempts_total,
                "simpledb_wal_proposal_retries_total" => wc.proposal_retries_total,
                "simpledb_wal_confirmation_probes_total" => wc.confirmation_probes_total,
                "simpledb_wal_confirmation_resolved_total" => wc.confirmation_resolved_total,
                "simpledb_wal_proposal_unknown_total" => wc.proposal_unknown_total,
                "simpledb_wal_pending_fallback_total" => wc.pending_fallback_total,
                "simpledb_wal_pending_snapshot_batches" => wc.pending_snapshot_batches,
                "simpledb_wal_pending_snapshot_oldest_ms" => wc.pending_snapshot_oldest_ms,
                "simpledb_wal_archive_batches_total" => wc.archive_batches_total,
                "simpledb_wal_archive_publish_us_total" => wc.archive_publish_us_total,
                "simpledb_wal_archive_remaining" => wc.archive_remaining,
                "simpledb_wal_archive_slot_wait_us_total" => wc.archive_slot_wait_us_total,
                "simpledb_wal_archive_inflight_bytes" => wc.archive_inflight_bytes,
                "simpledb_wal_archive_uploaded_bytes_total" => wc.archive_uploaded_bytes_total,
                "simpledb_wal_recovery_bytes_total" => wc.recovery_bytes_total,
                "simpledb_wal_recovery_slot_wait_us_total" => wc.recovery_slot_wait_us_total,
                "simpledb_wal_proposal_inflight_bytes" => wc.proposal_inflight_bytes,
                "simpledb_wal_background_io_isolated" => wc.background_io_isolated,
                "simpledb_wal_archive_admission_waits_total" => wc.archive_admission_waits_total,
                "simpledb_compaction_io_pct" => wc.compaction_io_pct,
                "simpledb_wal_overlap_batches_total" => wc.overlap_batches_total,
                "simpledb_wal_overlap_extra_txns_total" => wc.overlap_extra_txns_total,
                "simpledb_wal_previous_batch_wait_us_total" => wc.previous_batch_wait_us_total,
                "simpledb_wal_collect_budget_us_total" => wc.collect_budget_us_total,
                "simpledb_wal_collect_elapsed_us_total" => wc.collect_elapsed_us_total,
                "simpledb_wal_collect_windows_total" => wc.collect_windows_total,
                "simpledb_wal_collect_extra_txns_total" => wc.collect_extra_txns_total,
                "simpledb_wal_collect_empty_total" => wc.collect_empty_total,
                "simpledb_wal_collect_overshoot_us_total" => wc.collect_overshoot_us_total,
                "simpledb_wal_confirm_over_100ms_total" => wc.confirm_over_100ms_total,
                "simpledb_wal_proposal_elapsed_us_total" => wc.proposal_elapsed_us_total,
                "simpledb_wal_confirmation_elapsed_us_total" => wc.confirmation_elapsed_us_total,
                "simpledb_wal_proposal_slow_total" => wc.proposal_slow_total,
                "simpledb_wal_lease_admission_waits_total" => wc.lease_admission_waits_total,
                "simpledb_wal_oldest_pending_us" => wc.oldest_pending_us, "simpledb_wal_admission_rejected_total" => wc.rejected_total,
                "simpledb_wal_admission_rejected_oldest_age_total" => wc.rejected_oldest_age_total,
                "simpledb_wal_queue_us_total" => wc.queue_us_total, "simpledb_wal_encode_us_total" => wc.encode_us_total,
                "simpledb_wal_persist_us_total" => wc.persist_us_total, "simpledb_wal_persisted_batches_total" => wc.persisted_batches_total,
                "simpledb_wal_voter_collect_total" => wc.voter_collect_total, "simpledb_wal_voter_collect_us_total" => wc.voter_collect_us_total,
                "simpledb_wal_sync_confirmed_total" => wc.sync_confirmed_total, "simpledb_wal_durability_waits_total" => wc.durability_waits_total,
                "simpledb_wal_durability_wait_us_total" => wc.durability_wait_us_total,
                "simpledb_wal_prestage_hits_total" => wc.prestage_hits_total,
                "simpledb_wal_prestage_fallbacks_total" => wc.prestage_fallbacks_total,
                "simpledb_wal_quorum_confirm_us_total" => wc.quorum_confirm_us_total,
                "simpledb_wal_quorum_confirm_count" => wc.quorum_confirm_count,
                "simpledb_wal_quorum_confirm_ewma_us" => wc.quorum_confirm_ewma_us,
                "simpledb_wal_post_quorum_publish_us_total" => wc.post_quorum_publish_us_total,
                "simpledb_wal_pipelined_batches_total" => wc.pipelined_batches_total,
                "simpledb_compaction_io_throttle_active_total" => wc.io_throttle_active_total,
                "simpledb_active_txns" => active_txns,
                "simpledb_held_locks" => locks.held_entry_count(), "simpledb_deadlocks_total" => locks.deadlocks_total(),
                "simpledb_slow_queries_total" => diag.slow_queries_total(), "simpledb_auth_failures_total" => diag.auth_failures_total(),
                "simpledb_audit_exported_total" => diag.audit_exported_total(), "simpledb_audit_dropped_total" => diag.audit_dropped_total(),
                "simpledb_active_memtable_bytes" => s.active_memtable_bytes, "simpledb_l0_sst_count" => s.l0_sst_count,
                "simpledb_l1_sst_count" => s.l1_sst_count, "simpledb_l2_plus_sst_count" => s.l2_plus_sst_count,
                "simpledb_group_commit_batches_total" => s.group_commit_batches, "simpledb_group_commit_txns_total" => s.group_commit_txns,
                "simpledb_replica_pushed_wal_total" => s.pushed_wal_applied, "simpledb_object_store_gets_total" => s.object_store.gets,
                "simpledb_object_store_range_gets_total" => s.object_store.range_gets,
                "simpledb_object_store_puts_total" => s.object_store.puts + s.object_store.conditional_puts,
                "simpledb_block_cache_hits_l1_total" => s.cache.block_hits_l1, "simpledb_block_cache_hits_l2_total" => s.cache.block_hits_l2,
                "simpledb_block_cache_misses_total" => s.cache.block_misses,
                "simpledb_scan_range_total" => s.scan_amp.range_scans_total,
                "simpledb_scan_internal_keys_total" => s.scan_amp.internal_keys_visited,
                "simpledb_scan_mvcc_versions_skipped_total" => s.scan_amp.mvcc_versions_skipped,
                "simpledb_scan_visible_rows_total" => s.scan_amp.visible_rows_emitted,
                "simpledb_scan_seek_jumps_total" => s.scan_amp.seek_jumps_total,
                "simpledb_scan_seek_blocks_skipped_total" => s.scan_amp.seek_blocks_skipped,
            }
            let all_tenants = tenants.list_tenants_arc().await.ok(); if let Some(ref all) = all_tenants && !all.is_empty() {
                let live: std::collections::HashSet<&str> = all.iter().map(|t| t.slug.as_str()).collect(); self.prune_tenants(&live);
            }
            let emit_t = |out: &mut String, slug: &str, m: &TenantMetrics| {
                for (n, v) in [
                    ("simpledb_tenant_queries_total", m.sum(|s| &s.queries_total)), ("simpledb_tenant_writes_total", m.sum(|s| &s.writes_total)),
                    ("simpledb_tenant_rate_limited_total", m.sum(|s| &s.rate_limited_total)), ("simpledb_tenant_rows_returned_total", m.sum(|s| &s.rows_returned_total)),
                    ("simpledb_tenant_latency_us_sum", m.sum(|s| &s.latency_us_sum)),
                ] { let _ = writeln!(out, "{n}{{role=\"{r}\",tenant=\"{slug}\"}} {v}"); }
            }; let (mut em_q, mut om_q, mut om_s) = (1usize, 0usize, 0usize);
            emit_t(&mut out, DEFAULT_TENANT_SLUG, &self.default_tenant); for e in self.per_tenant.iter() {
                when!(e.key() == DEFAULT_TENANT_SLUG => continue); if em_q >= MAX_PROMETHEUS_TENANTS { om_q += 1; continue; }
                em_q += 1; emit_t(&mut out, e.key(), e.value());
            }
            if let Some(all) = all_tenants {
                let sb = sql.storage().all_tenant_storage_bytes(); for t in all.iter().take(MAX_PROMETHEUS_TENANTS) {
                    let (b, mem, sl) = (sb.get(&t.tenant_id).copied().unwrap_or(0), sql.tenant_memory_in_use(t.tenant_id), &t.slug);
                    let _ = writeln!(out, "simpledb_tenant_approx_storage_bytes{{role=\"{r}\",tenant=\"{sl}\"}} {b}");
                    let _ = writeln!(out, "simpledb_tenant_memory_bytes_in_use{{role=\"{r}\",tenant=\"{sl}\"}} {mem}");
                }
                om_s = all.len().saturating_sub(MAX_PROMETHEUS_TENANTS);
            }
            let omitted = om_q.max(om_s);
            when!(omitted > 0 => { let _ = writeln!(out, "simpledb_tenants_omitted_from_metrics{{role=\"{r}\"}} {omitted}"); }); out
        }
    }
}

pub fn append_copr_cache_metrics(out: &mut String, r: NodeRole, c: crate::internal_dist::CoprCacheSnapshot) {
    emit_g! { out, r,
        "simpledb_copr_cache_hits_total" => c.hits,
        "simpledb_copr_cache_misses_total" => c.misses,
        "simpledb_copr_cache_inserts_total" => c.inserts,
        "simpledb_copr_cache_coalesced_total" => c.coalesced,
        "simpledb_copr_cache_weighted_bytes" => c.weighted_bytes,
    }
}
