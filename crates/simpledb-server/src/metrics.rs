use std::fmt::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use dashmap::DashMap;
use simpledb_catalog::TenantRegistry;
use simpledb_common::NodeRole;
use simpledb_storage::StorageMetricsSnapshot;
use simpledb_txn::LockManager;

use crate::diagnostics::DiagnosticsStore;

/// Hard cap on per-tenant Prometheus time-series emitted per scrape to prevent cardinality explosion.
const MAX_PROMETHEUS_TENANTS: usize = 500;

#[derive(Default)]
struct TenantMetrics {
    queries_total: AtomicU64,
    writes_total: AtomicU64,
    rate_limited_total: AtomicU64,
    rows_returned_total: AtomicU64,
    latency_us_sum: AtomicU64,
}

pub struct ServerMetrics {
    role: NodeRole,
    per_tenant: DashMap<String, Arc<TenantMetrics>>,
}

impl ServerMetrics {
    pub fn new(role: NodeRole) -> Arc<Self> { Arc::new(Self { role, per_tenant: DashMap::new() }) }

    fn tenant(&self, slug: &str) -> Arc<TenantMetrics> {
        if let Some(hit) = self.per_tenant.get(slug) { return hit.value().clone(); }
        self.per_tenant.entry(slug.to_string()).or_insert_with(|| Arc::new(TenantMetrics::default())).value().clone()
    }

    pub fn record_query(&self, tenant_slug: &str, is_write: bool, rows: u64, latency_us: u64) {
        let m = self.tenant(tenant_slug);
        m.queries_total.fetch_add(1, Ordering::Relaxed);
        if is_write { m.writes_total.fetch_add(1, Ordering::Relaxed); }
        m.rows_returned_total.fetch_add(rows, Ordering::Relaxed);
        m.latency_us_sum.fetch_add(latency_us, Ordering::Relaxed);
    }

    pub fn record_rate_limited(&self, tenant_slug: &str) {
        self.tenant(tenant_slug).rate_limited_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn remove_tenant(&self, tenant_slug: &str) {
        self.per_tenant.remove(tenant_slug);
    }

    pub async fn render_prometheus(
        &self,
        s: &StorageMetricsSnapshot,
        active_txns: usize,
        tenants: &TenantRegistry,
        locks: &LockManager,
        diagnostics: &DiagnosticsStore,
    ) -> String {
        let mut out = String::with_capacity(2048);
        let r = self.role;
        let _ = writeln!(out, "# TYPE simpledb_visible_lsn gauge");
        for (name, val) in [
            ("simpledb_visible_lsn", s.visible_lsn),
            ("simpledb_durable_lsn", s.durable_lsn),
            ("simpledb_writer_epoch", s.writer_epoch),
            ("simpledb_manifest_id", s.manifest_id),
            ("simpledb_active_txns", active_txns as u64),
            ("simpledb_held_locks", locks.held_entry_count() as u64),
            ("simpledb_deadlocks_total", locks.deadlocks_total()),
            ("simpledb_slow_queries_total", diagnostics.slow_queries_total()),
            ("simpledb_auth_failures_total", diagnostics.auth_failures_total()),
            ("simpledb_audit_exported_total", diagnostics.audit_exported_total()),
            ("simpledb_audit_dropped_total", diagnostics.audit_dropped_total()),
            ("simpledb_active_memtable_bytes", s.active_memtable_bytes as u64),
            ("simpledb_l0_sst_count", s.l0_sst_count as u64),
            ("simpledb_l1_sst_count", s.l1_sst_count as u64),
            ("simpledb_l2_plus_sst_count", s.l2_plus_sst_count as u64),
            ("simpledb_group_commit_batches_total", s.group_commit_batches),
            ("simpledb_group_commit_txns_total", s.group_commit_txns),
            ("simpledb_replica_pushed_wal_total", s.pushed_wal_applied),
            ("simpledb_object_store_gets_total", s.object_store.gets),
            ("simpledb_object_store_range_gets_total", s.object_store.range_gets),
            ("simpledb_object_store_puts_total", s.object_store.puts + s.object_store.conditional_puts),
            ("simpledb_block_cache_hits_l1_total", s.cache.block_hits_l1),
            ("simpledb_block_cache_hits_l2_total", s.cache.block_hits_l2),
            ("simpledb_block_cache_misses_total", s.cache.block_misses),
        ] {
            let _ = writeln!(out, "{name}{{role=\"{r}\"}} {val}");
        }
        let mut emitted_q = 0usize;
        let mut omitted_q = 0usize;
        for e in self.per_tenant.iter() {
            if emitted_q >= MAX_PROMETHEUS_TENANTS {
                omitted_q += 1;
                continue;
            }
            emitted_q += 1;
            let (slug, m) = (e.key(), e.value());
            for (name, val) in [
                ("simpledb_tenant_queries_total", m.queries_total.load(Ordering::Relaxed)),
                ("simpledb_tenant_writes_total", m.writes_total.load(Ordering::Relaxed)),
                ("simpledb_tenant_rate_limited_total", m.rate_limited_total.load(Ordering::Relaxed)),
                ("simpledb_tenant_rows_returned_total", m.rows_returned_total.load(Ordering::Relaxed)),
                ("simpledb_tenant_latency_us_sum", m.latency_us_sum.load(Ordering::Relaxed)),
            ] {
                let _ = writeln!(out, "{name}{{role=\"{r}\",tenant=\"{slug}\"}} {val}");
            }
        }
        let mut omitted_s = 0usize;
        if let Ok(all) = tenants.list_tenants_arc().await {
            for t in all.iter().take(MAX_PROMETHEUS_TENANTS) {
                let _ = writeln!(out, "simpledb_tenant_approx_storage_bytes{{role=\"{r}\",tenant=\"{}\"}} {}", t.slug, tenants.approx_storage_bytes(t.tenant_id));
            }
            omitted_s = all.len().saturating_sub(MAX_PROMETHEUS_TENANTS);
        }
        let omitted = omitted_q.max(omitted_s);
        if omitted > 0 {
            let _ = writeln!(out, "simpledb_tenants_omitted_from_metrics{{role=\"{r}\"}} {omitted}");
        }
        out
    }
}
