//! TTL-bounded authentication decision cache on the Router.
use dashmap::DashMap;
use sha2::{Digest, Sha256};
use simpledb_common::TenantContext;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
const AUTH_CACHE_TTL: Duration = Duration::from_secs(5);
const AUTH_CACHE_MAX_ENTRIES: usize = 8_192;
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct CacheKey(String, String, [u8; 32]);
#[derive(Default)]
pub struct AuthDecisionCache {
    entries: DashMap<CacheKey, (TenantContext, Instant)>, pub hits: AtomicU64, pub misses: AtomicU64, pub invalidations: AtomicU64,
}

impl AuthDecisionCache {
    fn key(tenant: &str, cell_id: &str, bearer: Option<&str>) -> CacheKey {
        let mut h = Sha256::new(); if let Some(tok) = bearer { h.update(b"B:"); h.update(tok.as_bytes()); } else { h.update(b"N"); }
        CacheKey(tenant.to_ascii_lowercase(), cell_id.to_owned(), h.finalize().into())
    }
    pub fn get(&self, tenant: &str, cell_id: &str, bearer: Option<&str>) -> Option<TenantContext> {
        let k = Self::key(tenant, cell_id, bearer); if let Some(e) = self.entries.get(&k) {
            if e.value().1.elapsed() < AUTH_CACHE_TTL { self.hits.fetch_add(1, Ordering::Relaxed); return Some(e.value().0.clone()); }
            drop(e); self.entries.remove(&k);
        }
        self.misses.fetch_add(1, Ordering::Relaxed); None
    }
    pub fn put(&self, tenant: &str, cell_id: &str, bearer: Option<&str>, ctx: TenantContext) {
        if self.entries.len() >= AUTH_CACHE_MAX_ENTRIES {
            self.entries.retain(|_, (_, ts)| ts.elapsed() < AUTH_CACHE_TTL); if self.entries.len() >= AUTH_CACHE_MAX_ENTRIES { self.entries.clear(); }
        }
        self.entries.insert(Self::key(tenant, cell_id, bearer), (ctx, Instant::now()));
    }
    pub fn invalidate_tenant(&self, tenant: &str) {
        let lower = tenant.to_ascii_lowercase(); let before = self.entries.len();
        self.entries.retain(|k, _| k.0 != lower); if self.entries.len() < before { self.invalidations.fetch_add(1, Ordering::Relaxed); }
    }
    pub fn clear(&self) { if !self.entries.is_empty() { self.entries.clear(); self.invalidations.fetch_add(1, Ordering::Relaxed); } }
}

#[cfg(test)]
mod tests {
    use super::*;
    use simpledb_common::{ApiKeyRole, TenantQuota};
    #[test]
    fn auth_cache_hits_invalidates_and_isolates_tokens() {
        let cache = AuthDecisionCache::default();
        let ctx = TenantContext { tenant_id: 1, tenant_slug: "acme".into(), principal: "k1".into(), role: ApiKeyRole::ReadWrite, quota: TenantQuota::default(), ..TenantContext::default_tenant() };
        assert!(cache.get("acme", "cell-1", Some("tok-1")).is_none()); cache.put("acme", "cell-1", Some("tok-1"), ctx);
        assert!(cache.get("ACME", "cell-1", Some("tok-1")).is_some()); assert!(cache.get("acme", "cell-1", Some("tok-2")).is_none());
        assert!(cache.get("acme", "cell-2", Some("tok-1")).is_none()); cache.invalidate_tenant("acme");
        assert!(cache.get("acme", "cell-1", Some("tok-1")).is_none());
        assert_eq!((cache.hits.load(Ordering::Relaxed), cache.invalidations.load(Ordering::Relaxed)), (1, 1));
    }
}
