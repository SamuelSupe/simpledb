macro_rules! impl_ord_by {
    (@ord $ty:ty, |$a:ident, $b:ident| $cmp:expr) => {
        impl PartialOrd for $ty { #[inline] fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(o)) } }
        impl Ord for $ty { #[inline] fn cmp(&self, $b: &Self) -> std::cmp::Ordering { let $a = self; $cmp } }
    };
    ($ty:ty, |$a:ident, $b:ident| $cmp:expr) => {
        impl PartialEq for $ty { #[inline] fn eq(&self, o: &Self) -> bool { self.cmp(o) == std::cmp::Ordering::Equal } }
        impl Eq for $ty {}
        crate::impl_ord_by!(@ord $ty, |$a, $b| $cmp);
    };
}
macro_rules! def_fns {
    ($($(#[$m:meta])* $v:vis fn $n:ident ($($p:tt)*) $(-> $r:ty)? { $($b:tt)* })*) => {
        $($(#[$m])* $v fn $n ($($p)*) $(-> $r)? { $($b)* })*
    };
}
macro_rules! const_u8 {
    ($v:vis $($n:ident = $x:expr),* $(,)?) => { $($v const $n: u8 = $x;)* };
}
macro_rules! ensure {
    ($c:expr => $e:expr) => {
        if !$c {
            return Err($e);
        }
    };
    ($c:expr, $e:expr) => {
        if !$c {
            return Err($e);
        }
    };
}
pub(crate) use impl_ord_by;
pub mod codec;
pub mod config;
pub mod error;
#[cfg(feature = "etcd")]
pub mod etcd;
pub mod json_schema;
pub mod jsonb;
pub mod timestamp;
pub mod types;
pub use codec::{DATA_TAG_MVCC_DATA, DATA_TAG_MVCC_LOCK, DATA_TAG_MVCC_WRITE};
pub use error::{DbError, DbResult};
pub use rust_decimal::Decimal;
use std::time::{SystemTime, UNIX_EPOCH};
pub use timestamp::GlobalTs;
pub use types::{
    ApiKeyRole, Collation, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_ID, DEFAULT_TENANT_SLUG,
    DataType, DatabaseId, Datum, Durability, Epoch, IndexId, IsolationLevel, Lsn, NodeRole, PathId,
    Privilege, RbacGrant, RbacRole, ReadPreference, Row, RowBatch, TableId, TenantContext,
    TenantId, TenantQuota, TenantStatus, TxId, TxToken, cmp_str_ci, expand_builtin_rbac_role,
    is_builtin_rbac_role, is_rbac_wildcard, rbac_pattern_matches,
};
def_fns! {
    #[inline] fn since_epoch() -> std::time::Duration { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default() }
    #[inline] pub fn now_unix_nanos() -> u64 { since_epoch().as_nanos() as u64 }
    #[inline] pub fn now_unix_ms() -> u64 { since_epoch().as_millis() as u64 }
    #[inline] pub fn now_unix_secs() -> u64 { since_epoch().as_secs() }
    #[inline] pub fn fnv1a_64(b: &[u8]) -> u64 { b.iter().fold(0xcbf29ce484222325u64, |h, &x| (h ^ x as u64).wrapping_mul(0x100000001b3)) }
    pub fn short_id(prefix: &str, len: usize) -> String { let r = uuid::Uuid::new_v4().simple().to_string(); format!("{prefix}{}", &r[..len.min(r.len())]) }
}
#[inline]
pub fn splitmix64(s: &mut u64) -> u64 {
    *s = s.wrapping_add(0x9e3779b97f4a7c15);
    let z = (*s ^ (*s >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb);
    z ^ (z >> 31)
}
// BUG-56c: length-hiding, compiler-fenced constant-time equality via fixed 32-byte SHA-256 digests.
pub fn const_time_eq(a: &[u8], b: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    let (da, db) = (Sha256::digest(a), Sha256::digest(b));
    let diff = (0..32).fold(0u8, |d, i| d | std::hint::black_box(da[i] ^ db[i]));
    std::hint::black_box(diff == 0) & std::hint::black_box(a.len() == b.len())
}
pub fn enc_json<T: serde::Serialize>(v: &T) -> DbResult<bytes::Bytes> {
    serde_json::to_vec(v)
        .map(Into::into)
        .map_err(|e| DbError::Internal(format!("json encode: {e}")))
}
pub fn dec_json<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    serde_json::from_slice(raw).map_err(|e| DbError::Corruption(format!("json decode: {e}")))
}
