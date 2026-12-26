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

const HEX: &[u8; 16] = b"0123456789abcdef";

#[inline]
fn next_fast_u128() -> u128 {
    use std::cell::Cell;
    thread_local! {
        static STATE: Cell<[u64; 2]> = Cell::new({
            let (a, b) = Uuid::new_v4().as_u64_pair();
            [a | 1, b | 1]
        });
    }
    STATE.with(|c| {
        let mut s = c.get();
        let mut x = s[0];
        let y = s[1];
        s[0] = y;
        x ^= x << 23;
        s[1] = x ^ y ^ (x >> 17) ^ (y >> 26);
        let lo = s[1].wrapping_add(y);
        let mut z = lo.wrapping_add(0x9e3779b97f4a7c15);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
        let hi = z ^ (z >> 31);
        c.set(s);
        ((hi as u128) << 64) | (lo as u128)
    })
}

#[inline]
fn fill_receipt_key_prefix(tid: TenantId, buf: &mut [u8; 53]) {
    buf[0] = codec::NS_TENANT;
    buf[1..9].copy_from_slice(&tid.to_be_bytes());
    buf[9] = codec::TENANT_NS_CATALOG;
    buf[10..15].copy_from_slice(b"idem/");
    buf[15..21].copy_from_slice(codec::TX_RECEIPT_KEY_PREFIX.as_bytes());
}

#[inline]
fn next_fast_v4_bytes() -> [u8; 16] {
    let mut bytes = next_fast_u128().to_be_bytes();
    // Stamp RFC 4122 UUIDv4 version (0100) and variant (10xx) bits.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    bytes
}

#[inline]
fn encode_hex_bytes(bytes: &[u8; 16], out: &mut [u8]) {
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX[(b >> 4) as usize];
        out[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
}

fn choose_slice(tid: TenantId, initial: &str, preferred: impl Fn(&[u8]) -> bool) -> String {
    let init_key = key(tid, initial);
    if preferred(init_key.as_ref()) {
        return initial.to_owned();
    }
    // Zero-allocation stack-buffer search (up to 512 tries -> <1e-18 miss rate on 12 shards,
    // eliminating silent single-shard -> 2PC fallback cascades on hot keys).
    let mut buf = [0u8; 53];
    fill_receipt_key_prefix(tid, &mut buf);
    for _ in 0..512 {
        let bytes = next_fast_v4_bytes();
        encode_hex_bytes(&bytes, &mut buf[21..53]);
        if preferred(&buf) {
            let cand = std::str::from_utf8(&buf[21..53]).expect("ascii hex").to_owned();
            debug_assert_eq!(key(tid, &cand).as_ref(), &buf[..]);
            return cand;
        }
    }
    initial.to_owned()
}

fn choose(tid: TenantId, initial: &str, preferred: impl Fn(&Bytes) -> bool) -> String {
    if !preferred(&key(tid, initial)) {
        for _ in 0..512 {
            let mut hex = [0u8; 32];
            encode_hex_bytes(&next_fast_v4_bytes(), &mut hex);
            let candidate = std::str::from_utf8(&hex).expect("ascii hex");
            if preferred(&key(tid, candidate)) {
                return candidate.to_owned();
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

    /// Zero-allocation slice-predicate variant of [`Self::place`].
    pub fn place_slice(&self, tid: TenantId, preferred: impl Fn(&[u8]) -> bool) -> Bytes {
        let selected = self
            .assigned
            .get_or_init(|| choose_slice(tid, &self.initial, preferred));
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

    #[tokio::test]
    async fn place_slice_matches_encode_idem_key_and_hits_target_shard() {
        use sha2::{Digest, Sha256};
        for target in 0u16..12 {
            scope(async move {
                let original = generate(true);
                let receipt = current().unwrap();
                let placed = receipt.place_slice(7, |k| {
                    let h = Sha256::digest(k);
                    (u16::from_be_bytes([h[0], h[1]]) % 12) == target
                });
                let h = Sha256::digest(&placed);
                assert_eq!(u16::from_be_bytes([h[0], h[1]]) % 12, target);
                let final_id = response_id(&original).unwrap();
                assert_eq!(placed, key(7, &final_id));
            })
            .await;
        }
    }

    #[tokio::test]
    async fn placed_receipts_preserve_rfc4122_uuid_v4_bits() {
        use sha2::{Digest, Sha256};
        let assert_v4 = |hex_id: &str| {
            let parsed = Uuid::parse_str(hex_id).expect("valid 32-char hex UUID");
            assert_eq!(
                parsed.get_version(),
                Some(uuid::Version::Random),
                "receipt {hex_id} must be UUIDv4"
            );
            assert_eq!(
                parsed.get_variant(),
                uuid::Variant::RFC4122,
                "receipt {hex_id} must use RFC4122 variant"
            );
        };
        for i in 0..256u16 {
            let target = i % 12;
            scope(async move {
                let original = generate(true);
                assert_v4(&original);
                let receipt = current().unwrap();
                let placed = receipt.place_slice(7, |k| {
                    let h = Sha256::digest(k);
                    (u16::from_be_bytes([h[0], h[1]]) % 12) == target
                });
                let final_id = response_id(&original).unwrap();
                assert_v4(&final_id);
                assert_eq!(placed, key(7, &final_id));
            })
            .await;
            scope(async move {
                let original = generate(true);
                let receipt = current().unwrap();
                let placed = receipt.place(7, |k| {
                    let h = Sha256::digest(k);
                    (u16::from_be_bytes([h[0], h[1]]) % 12) == target
                });
                let final_id = response_id(&original).unwrap();
                assert_v4(&final_id);
                assert_eq!(placed, key(7, &final_id));
            })
            .await;
        }
        fn shard_of(k: &[u8]) -> u64 {
            let h = Sha256::digest(k);
            2 + u64::from(u16::from_be_bytes([h[0], h[1]]) % 12)
        }
        for i in 0..64u64 {
            let idem = format!("idem-{i}");
            let bound = scope_with_placement(shard_of, async { generate_bound(7, &idem) }).await;
            assert_v4(&bound);
            assert_eq!(
                shard_of(&codec::encode_idem_key(7, &idem)),
                shard_of(&key(7, &bound))
            );
        }
    }
}
