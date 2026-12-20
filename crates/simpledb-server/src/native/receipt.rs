//! Choose a server-generated receipt ID before the first data proposal.
//! The public ID is opaque. Its ordinary bucket lookup never changes.
use bytes::Bytes;
use simpledb_common::{TenantId, codec};
use std::sync::{Arc, OnceLock};
use uuid::Uuid;

tokio::task_local! {
    static GENERATED: OnceLock<Arc<Generated>>;
    static RECEIPT_GROUP: fn(&[u8]) -> u64;
}

pub struct Generated {
    initial: String,
    assigned: OnceLock<String>,
}

/// Restricted to a single native HTTP request. Explicit client IDs, scripts
/// and background work do not register an allocation.
pub async fn scope<F: std::future::Future>(f: F) -> F::Output {
    GENERATED.scope(OnceLock::new(), f).await
}

pub async fn scope_with_placement<F: std::future::Future>(group: fn(&[u8]) -> u64, f: F) -> F::Output {
    RECEIPT_GROUP.scope(group, scope(f)).await
}

/// An idempotency result embeds the public ID before commit. Choose it once
/// beside the result's known owner, without registering a later relocation.
pub(crate) fn generate_bound(tid: TenantId, idem: &str) -> String {
    let Ok(group) = RECEIPT_GROUP.try_with(|g| *g) else { return generate(false); };
    let owner = group(&codec::encode_idem_key(tid, idem));
    choose(tid, &generate(false), |k| group(k) == owner)
}

pub(crate) fn generate(allow_placement: bool) -> String {
    let initial = Uuid::new_v4().simple().to_string();
    if allow_placement {
        let _ = GENERATED.try_with(|slot| {
            let _ = slot.set(Arc::new(Generated {
                initial: initial.clone(),
                assigned: OnceLock::new(),
            }));
        });
    }
    initial
}

pub fn current() -> Option<Arc<Generated>> {
    GENERATED
        .try_with(|slot| slot.get().cloned())
        .ok()
        .flatten()
}

pub(crate) fn response_id(original: &str) -> Option<String> {
    let receipt = current()?;
    (receipt.initial == original)
        .then(|| receipt.assigned.get().cloned())
        .flatten()
}

fn key(tid: TenantId, id: &str) -> Bytes {
    codec::encode_idem_key(tid, &codec::tx_receipt_idem_key(id))
}

fn choose(tid: TenantId, initial: &str, preferred: impl Fn(&Bytes) -> bool) -> String {
    if !preferred(&key(tid, initial)) {
        // Bound work even for many groups and sparse placement maps.
        for _ in 0..64 {
            let candidate = Uuid::new_v4().simple().to_string();
            if preferred(&key(tid, &candidate)) {
                return candidate;
            }
        }
    }
    initial.to_owned()
}

impl Generated {
    pub fn original_key(&self, tid: TenantId) -> Bytes {
        key(tid, &self.initial)
    }

    /// Only the UUID can be selected. Never change the owner of a bucket
    /// or reassign an ID after a retry, timeout or ambiguous response.
    pub fn place(&self, tid: TenantId, preferred: impl Fn(&Bytes) -> bool) -> Bytes {
        let selected = self.assigned.get_or_init(|| choose(tid, &self.initial, preferred));
        key(tid, selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn final_id_survives_a_changed_preference_and_never_overrides_client_ids() {
        scope(async {
            let original = generate(true);
            let receipt = current().unwrap();
            let initial = receipt.original_key(7);
            let placed = receipt.place(7, |k| *k != initial);
            assert_ne!(placed, initial);
            assert_eq!(receipt.place(7, |_| false), placed);
            assert_eq!(key(7, &response_id(&original).unwrap()), placed);
            assert!(response_id("client-id").is_none());
            scope(async {
                let _ = generate(false);
                assert!(current().is_none());
            })
            .await;
            assert_eq!(key(7, &response_id(&original).unwrap()), placed);
        })
        .await;
        assert!(current().is_none());
    }
}
