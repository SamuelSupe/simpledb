//! Best-effort admission for contending multi-Cell point writes. One anchor
//! per batch avoids cross-Cell wait cycles. MVCC still arbitrates overlaps
//! with other anchors, non-point writes and expired turns.
use crate::DistributedRuntime;
use simpledb_common::now_unix_ms;
use simpledb_server::internal_dist::wire::{DistRpcReq, DistRpcResp};
use simpledb_sql::DistributedPlan;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::Duration;

pub(crate) struct HotRows(Box<[AtomicU64]>);
impl Default for HotRows {
    fn default() -> Self {
        Self((0..8192).map(|_| AtomicU64::new(0)).collect())
    }
}

pub(crate) struct Turn {
    router: Weak<DistributedRuntime>,
    cell: String,
    key: u64,
    id: u128,
}

impl Drop for Turn {
    fn drop(&mut self) {
        let Some(router) = self.router.upgrade() else {
            return;
        };
        let cell = std::mem::take(&mut self.cell);
        let req = DistRpcReq::ReleaseWriteTurn(self.key, self.id);
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let _ = router
                    .rpc_cell_timeout(&cell, &req, Duration::from_millis(500))
                    .await;
            });
        }
    }
}

// Order by actual row, independent of SQL order, physical partition number
// and the idempotency bucket. Never acquire multiple turns for a transaction.
pub(crate) fn anchor(plans: &[DistributedPlan]) -> Option<(&str, u64)> {
    let mut first = None;
    let mut several = false;
    let mut smallest = None;
    for p in plans {
        let DistributedPlan::DistributedDml {
            meta,
            targets,
            pk_logical_key: Some(pk),
            ..
        } = p
        else {
            return None;
        };
        let [placement] = targets.as_slice() else {
            return None;
        };
        let cell = placement.cell_id.as_str();
        several |= *first.get_or_insert(cell) != cell;
        let row = (meta.tenant_slug.as_str(), meta.schema.table_id, pk.as_ref());
        if smallest.as_ref().is_none_or(|(other, _)| row < *other) {
            smallest = Some((row, cell));
        }
    }
    let (row, cell) = smallest.filter(|_| several)?;
    let mut hasher = DefaultHasher::new();
    row.hash(&mut hasher);
    Some((cell, hasher.finish()))
}

impl DistributedRuntime {
    pub(crate) fn track_contention(&self, plans: &[DistributedPlan]) {
        if let Some((_, key)) = anchor(plans) {
            self.mark_hot(key);
        }
    }

    fn mark_hot(&self, key: u64) {
        let hot = &self.hot_rows.0;
        hot[key as usize % hot.len()].store(
            now_unix_ms().saturating_add(self.cfg.lock_ttl_ms as u64),
            Ordering::Relaxed,
        );
    }

    // Uncontended Async Commit keeps its original round trip.
    pub(crate) fn hot_anchor<'a>(&self, plans: &'a [DistributedPlan]) -> Option<(&'a str, u64)> {
        let (cell, key) = anchor(plans)?;
        let hot = &self.hot_rows.0;
        (hot[key as usize % hot.len()].load(Ordering::Relaxed) > now_unix_ms())
            .then_some((cell, key))
    }

    pub(crate) async fn write_turn(self: &Arc<Self>, (cell, key): (&str, u64)) -> Option<Turn> {
        let id = uuid::Uuid::new_v4().as_u128();
        let req = DistRpcReq::AcquireWriteTurn(key, id);
        match self
            .rpc_cell_timeout(cell, &req, Duration::from_secs(1))
            .await
        {
            Ok(DistRpcResp::WriteTurn { granted, waited }) => {
                // Keep scheduling an actively contended row without periodically
                // forcing another collision to rediscover that it is hot.
                if waited {
                    self.mark_hot(key);
                }
                granted.then(|| Turn {
                    router: Arc::downgrade(self),
                    cell: cell.into(),
                    key,
                    id,
                })
            }
            _ => None,
        }
    }
}
