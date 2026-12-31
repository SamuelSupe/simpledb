//! Choose a server-generated receipt ID before the first data proposal.
//! The public ID is opaque and RFC 4122 UUIDv4 compliant; for standard 32-hex
//! receipt keys (`encode_idem_key(tid, "__txr:<32-hex>")`), its top 12 bits
//! (first 3 hex characters) directly encode the 0..4096 routing bucket so
//! placement onto any target shard is O(1) with zero SHA-256 or brute-force loops.
use bytes::Bytes;
use sha2::{Digest, Sha256};
use simpledb_common::{TenantId, codec};
use std::sync::{Arc, OnceLock};
use uuid::Uuid;

pub const BUCKET_COUNT: usize = 4096;

tokio::task_local! {
    static GENERATED: OnceLock<Arc<Generated>>;
    static RECEIPT_BUCKET: fn(&[u8]) -> Option<u16>;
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

/// Runs `f` with an O(1) placement resolver mapping an `idem/` key to a target
/// 12-bit receipt bucket (`0..4096`) owned by the same shard, so `generate_bound`
/// co-locates receipts deterministically without brute-force probing.
pub async fn scope_with_placement<F: std::future::Future>(
    bucket_for_key: fn(&[u8]) -> Option<u16>,
    f: F,
) -> F::Output {
    RECEIPT_BUCKET.scope(bucket_for_key, scope(f)).await
}

/// An idempotency result embeds the public ID before commit. Choose it once
/// beside the result's known owner in O(1), without registering a later relocation.
pub fn generate_bound(tid: TenantId, idem: &str) -> String {
    let Ok(bucket_for_key) = RECEIPT_BUCKET.try_with(|f| *f) else {
        return generate(false);
    };
    let idem_key = codec::encode_idem_key(tid, idem);
    match bucket_for_key(&idem_key).filter(|&b| usize::from(b) < BUCKET_COUNT) {
        Some(bucket) => generate_for_bucket(bucket),
        None => generate(false),
    }
}

pub fn generate(allow_placement: bool) -> String {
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

pub fn response_id(original: &str) -> Option<String> {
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
fn hex_nibble(b: u8) -> Option<u16> {
    match b {
        b'0'..=b'9' => Some(u16::from(b - b'0')),
        b'a'..=b'f' => Some(u16::from(b - b'a' + 10)),
        b'A'..=b'F' => Some(u16::from(b - b'A' + 10)),
        _ => None,
    }
}

/// Extracts the 12-bit bucket index (`0..4096`) from the first 3 hex characters
/// of a 32-hex receipt ID.
#[inline]
pub fn embedded_bucket_hex(hex_id: &[u8]) -> Option<u16> {
    if hex_id.len() != 32 || !hex_id.iter().all(u8::is_ascii_hexdigit) {
        return None;
    }
    let n0 = hex_nibble(hex_id[0])?;
    let n1 = hex_nibble(hex_id[1])?;
    let n2 = hex_nibble(hex_id[2])?;
    Some((n0 << 8) | (n1 << 4) | n2)
}

/// Extracts the embedded 12-bit bucket index (`0..4096`) from an encoded standard
/// 32-hex transaction receipt key (`encode_idem_key(tid, "__txr:<32-hex>")`).
/// Returns `None` for non-receipt `idem/` keys, principal-scoped client tx IDs,
/// and non-32-hex user tx IDs.
#[inline]
pub fn embedded_bucket(k: &[u8]) -> Option<u16> {
    const PFX: &[u8] = codec::TX_RECEIPT_KEY_PREFIX.as_bytes();
    const ID_OFF: usize = 15 + PFX.len();
    if k.len() != ID_OFF + 32 || !codec::is_idem_key(k) || &k[15..ID_OFF] != PFX {
        return None;
    }
    embedded_bucket_hex(&k[ID_OFF..])
}

/// Deterministic 12-bit routing bucket (`0..4096`) for any `idem/` key:
/// - Standard 32-hex receipt keys derive their bucket directly from the first 3
///   hex characters (O(1), zero SHA-256).
/// - All other `idem/` keys (idempotency records, principal-scoped client tx IDs,
///   non-32-hex tx IDs) route via `Sha256(k)[0..2] % 4096`.
#[inline]
pub fn bucket_for_key(k: &[u8]) -> u16 {
    if let Some(bucket) = embedded_bucket(k) {
        return bucket;
    }
    let h = Sha256::digest(k);
    u16::from_be_bytes([h[0], h[1]]) & 0x0fff
}

#[inline]
fn encode_hex_bytes(bytes: &[u8; 16], out: &mut [u8; 32]) {
    for (i, &b) in bytes.iter().enumerate() {
        out[i * 2] = HEX[(b >> 4) as usize];
        out[i * 2 + 1] = HEX[(b & 0x0f) as usize];
    }
}

/// Stamps a 12-bit `bucket` (`0..4096`) into the top 12 bits of `bytes[0..2]`
/// (the first 3 hex nibbles) while enforcing RFC 4122 UUIDv4 version/variant bits.
#[inline]
fn stamp_bucket_bytes(bytes: &mut [u8; 16], bucket: u16) {
    debug_assert!(usize::from(bucket) < BUCKET_COUNT);
    let b = bucket & 0x0fff;
    bytes[0] = (b >> 4) as u8;
    bytes[1] = (((b & 0x0f) as u8) << 4) | (bytes[1] & 0x0f);
    // Stamp RFC 4122 UUIDv4 version (0100) and variant (10xx) bits.
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
}

/// Generates a fresh RFC 4122 UUIDv4 (32 lowercase hex chars) whose top 12 bits
/// encode `bucket` (`0..4096`).
pub fn generate_for_bucket(bucket: u16) -> String {
    let mut bytes = Uuid::new_v4().into_bytes();
    stamp_bucket_bytes(&mut bytes, bucket);
    let mut hex = [0u8; 32];
    encode_hex_bytes(&bytes, &mut hex);
    std::str::from_utf8(&hex).expect("ascii hex").to_owned()
}

fn choose_bucket(initial: &str, target_bucket: Option<u16>) -> String {
    let Some(bucket) = target_bucket.filter(|&b| usize::from(b) < BUCKET_COUNT) else {
        return initial.to_owned();
    };
    if embedded_bucket_hex(initial.as_bytes()) == Some(bucket) {
        return initial.to_owned();
    }
    if initial.len() == 32 && initial.as_bytes().iter().all(u8::is_ascii_hexdigit) {
        let mut out = initial.as_bytes().to_vec();
        out[0] = HEX[((bucket >> 8) & 0x0f) as usize];
        out[1] = HEX[((bucket >> 4) & 0x0f) as usize];
        out[2] = HEX[(bucket & 0x0f) as usize];
        // `initial` comes from `Uuid::new_v4()`, so byte 6 (hex 12..14) and
        // byte 8 (hex 16..18) already preserve RFC 4122 UUIDv4 version/variant bits.
        let chosen = String::from_utf8(out).expect("ascii hex");
        debug_assert_eq!(embedded_bucket_hex(chosen.as_bytes()), Some(bucket));
        return chosen;
    }
    generate_for_bucket(bucket)
}

impl Generated {
    pub fn original_key(&self, tid: TenantId) -> Bytes {
        key(tid, &self.initial)
    }

    /// Returns the 12-bit bucket already embedded in the initial random UUIDv4.
    #[inline]
    pub fn initial_bucket(&self) -> Option<u16> {
        embedded_bucket_hex(self.initial.as_bytes())
    }

    /// Deterministically places the receipt into `target_bucket` (`0..4096`) in O(1)
    /// by stamping those 12 bits into the first 3 hex nibbles of the UUIDv4.
    /// Falls back safely to the initial random UUIDv4 when `target_bucket` is `None`
    /// or out of range. Never reassigns an ID after a retry, timeout, or ambiguous response.
    pub fn place_bucket(&self, tid: TenantId, target_bucket: Option<u16>) -> Bytes {
        let selected = self
            .assigned
            .get_or_init(|| choose_bucket(&self.initial, target_bucket));
        key(tid, selected)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn assert_rfc4122_v4(hex_id: &str) {
        assert_eq!(hex_id.len(), 32, "receipt {hex_id} must be 32 hex chars");
        assert!(
            hex_id.bytes().all(|b| b.is_ascii_hexdigit()),
            "receipt {hex_id} must be ASCII hex"
        );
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
    }

    fn build_cluster_buckets(num_groups: usize) -> (Vec<u64>, BTreeMap<u64, u16>) {
        let buckets: Vec<u64> = (0..BUCKET_COUNT)
            .map(|b| 2 + (b % num_groups) as u64)
            .collect();
        let mut group_to_bucket = BTreeMap::new();
        for (b, &g) in buckets.iter().enumerate() {
            group_to_bucket.entry(g).or_insert(b as u16);
        }
        (buckets, group_to_bucket)
    }

    #[tokio::test]
    async fn final_id_survives_a_changed_preference_and_never_overrides_client_ids() {
        scope(async {
            let original = generate(true);
            let receipt = current().unwrap();
            let initial = receipt.original_key(7);
            let init_bucket = receipt.initial_bucket().unwrap();
            let other_bucket = (init_bucket + 1) % (BUCKET_COUNT as u16);
            let placed = receipt.place_bucket(7, Some(other_bucket));
            assert_ne!(placed, initial);
            assert_eq!(bucket_for_key(&placed), other_bucket);
            // Subsequent placement attempts with a different bucket MUST keep the first assignment.
            assert_eq!(
                receipt.place_bucket(7, Some((other_bucket + 1) % (BUCKET_COUNT as u16))),
                placed
            );
            assert_eq!(receipt.place_bucket(7, None), placed);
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
    async fn place_bucket_colocates_o1_for_12_256_and_4096_groups() {
        for num_groups in [12usize, 256, 4096] {
            let (buckets, group_to_bucket) = build_cluster_buckets(num_groups);
            assert_eq!(group_to_bucket.len(), num_groups);
            let buckets_ref = &buckets;
            for g in 2..(2 + num_groups as u64) {
                let target_bucket = group_to_bucket.get(&g).copied();
                assert!(target_bucket.is_some());
                let placed_group = scope(async move {
                    let original = generate(true);
                    let receipt = current().unwrap();
                    let placed = receipt.place_bucket(7, target_bucket);
                    let final_id = response_id(&original).unwrap();
                    assert_rfc4122_v4(&final_id);
                    assert_eq!(placed, key(7, &final_id));
                    buckets_ref[usize::from(bucket_for_key(&placed))]
                })
                .await;
                assert_eq!(
                    placed_group, g,
                    "100% first-try O(1) co-location failed for group {g} in {num_groups}-group cluster"
                );
            }
        }
    }

    #[tokio::test]
    async fn placed_and_bound_receipts_preserve_rfc4122_uuid_v4_bits_across_all_buckets() {
        for bucket in 0..(BUCKET_COUNT as u16) {
            let direct = generate_for_bucket(bucket);
            assert_rfc4122_v4(&direct);
            assert_eq!(embedded_bucket(&key(7, &direct)), Some(bucket));
            assert_eq!(bucket_for_key(&key(7, &direct)), bucket);
        }

        // Verify fallback when target_bucket is None or out of range (>= 4096).
        for bad_target in [None, Some(4096u16), Some(u16::MAX)] {
            scope(async move {
                let original = generate(true);
                let receipt = current().unwrap();
                let placed = receipt.place_bucket(7, bad_target);
                let final_id = response_id(&original).unwrap();
                assert_eq!(final_id, original);
                assert_rfc4122_v4(&final_id);
                assert_eq!(placed, key(7, &final_id));
            })
            .await;
        }

        // Verify `generate_bound` O(1) co-location and RFC 4122 v4 compliance across 12, 256, 4096 groups.
        fn resolver_12(k: &[u8]) -> Option<u16> {
            let owner = 2 + (usize::from(bucket_for_key(k)) % 12) as u64;
            Some((owner - 2) as u16)
        }
        fn resolver_256(k: &[u8]) -> Option<u16> {
            let owner = 2 + (usize::from(bucket_for_key(k)) % 256) as u64;
            Some((owner - 2) as u16)
        }
        fn resolver_4096(k: &[u8]) -> Option<u16> {
            Some(bucket_for_key(k))
        }
        type BucketResolver = fn(&[u8]) -> Option<u16>;
        let cases: &[(usize, BucketResolver)] = &[
            (12, resolver_12),
            (256, resolver_256),
            (4096, resolver_4096),
        ];
        for &(num_groups, resolver) in cases {
            for i in 0..128u64 {
                let idem = format!("v1:principal-a:idem-{num_groups}-{i}");
                let bound =
                    scope_with_placement(resolver, async { generate_bound(7, &idem) }).await;
                assert_rfc4122_v4(&bound);
                let idem_key = codec::encode_idem_key(7, &idem);
                let rc_key = key(7, &bound);
                let idem_group = 2 + (usize::from(bucket_for_key(&idem_key)) % num_groups) as u64;
                let rc_group = 2 + (usize::from(bucket_for_key(&rc_key)) % num_groups) as u64;
                assert_eq!(
                    rc_group, idem_group,
                    "generate_bound must co-locate receipt with idem key for {num_groups} groups"
                );
            }
        }

        // Verify `generate_bound` falls back safely when resolver returns None or outside scope.
        fn resolver_none(_k: &[u8]) -> Option<u16> {
            None
        }
        let fallback_none =
            scope_with_placement(resolver_none, async { generate_bound(7, "idem-none") }).await;
        assert_rfc4122_v4(&fallback_none);
        let fallback_unscoped = generate_bound(7, "idem-unscoped");
        assert_rfc4122_v4(&fallback_unscoped);
    }

    #[test]
    fn bucket_for_key_routes_32_hex_receipts_directly_and_other_idem_keys_via_sha256() {
        // 1. Standard 32-hex receipt keys (both lowercase and uppercase) decode first 3 hex nibbles.
        let lower_id = "abc01234567849abcdef0123456789ab";
        let upper_id = "ABC01234567849ABCDEF0123456789AB";
        assert_eq!(embedded_bucket(&key(1, lower_id)), Some(0xabc));
        assert_eq!(bucket_for_key(&key(1, lower_id)), 0xabc);
        assert_eq!(embedded_bucket(&key(1, upper_id)), Some(0xabc));
        assert_eq!(bucket_for_key(&key(1, upper_id)), 0xabc);

        // 2. Non-32-hex user tx IDs, principal-scoped tx IDs, and arbitrary idem/ keys use Sha256 % 4096.
        let non_receipt_keys = [
            codec::encode_idem_key(1, "v1:query:order-12345"),
            codec::encode_idem_key(1, "native/deadbeef"),
            codec::encode_idem_key(1, &codec::tx_receipt_idem_key("custom-tx-001")),
            codec::encode_idem_key(
                1,
                &codec::tx_receipt_idem_key("p:deadbeef:abc01234567849abcdef0123456789ab"),
            ),
            // 32 chars, but contains non-hex 'g' -> falls back to Sha256.
            codec::encode_idem_key(
                1,
                &codec::tx_receipt_idem_key("gbc01234567849abcdef0123456789ab"),
            ),
        ];
        for k in &non_receipt_keys {
            assert!(embedded_bucket(k).is_none());
            let h = Sha256::digest(k);
            let expected = u16::from_be_bytes([h[0], h[1]]) % 4096;
            assert_eq!(bucket_for_key(k), expected);
        }
    }
}
