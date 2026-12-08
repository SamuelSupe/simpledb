pub mod codec; pub mod config; pub mod error; pub mod json_schema; pub mod jsonb; pub mod types; pub use error::{DbError, DbResult};
pub use types::{ ApiKeyRole, Collation, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_ID, DEFAULT_TENANT_SLUG,
    DataType, DatabaseId, Datum, Durability, Epoch, IndexId, IsolationLevel, Lsn, NodeRole, PathId,
    Privilege, RbacGrant, RbacRole, ReadPreference, Row, RowBatch, TableId, TenantContext, TenantId, TenantQuota, TenantStatus, TxId, TxToken, cmp_str_ci, expand_builtin_rbac_role, is_builtin_rbac_role, is_rbac_wildcard, rbac_pattern_matches, };
use std::time::{SystemTime, UNIX_EPOCH};
#[inline] fn since_epoch() -> std::time::Duration { SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default() }
#[inline] pub fn now_unix_nanos() -> u64 { since_epoch().as_nanos() as u64 }
#[inline] pub fn now_unix_ms() -> u64 { since_epoch().as_millis() as u64 }
#[inline] pub fn now_unix_secs() -> u64 { since_epoch().as_secs() }
#[inline] pub fn fnv1a_64(b: &[u8]) -> u64 { b.iter().fold(0xcbf29ce484222325u64, |h, &x| (h ^ x as u64).wrapping_mul(0x100000001b3)) }
#[inline] pub fn splitmix64(s: &mut u64) -> u64 { *s = s.wrapping_add(0x9e3779b97f4a7c15);
    let z = (*s ^ (*s >> 30)).wrapping_mul(0xbf58476d1ce4e5b9); let z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb); z ^ (z >> 31) }
pub fn short_id(prefix: &str, len: usize) -> String { let r = uuid::Uuid::new_v4().simple().to_string(); format!("{prefix}{}", &r[..len.min(r.len())]) }
#[inline] pub fn const_time_eq(a: &[u8], b: &[u8]) -> bool { a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0 }
pub fn enc_json<T: serde::Serialize>(v: &T) -> DbResult<bytes::Bytes> { serde_json::to_vec(v).map(bytes::Bytes::from).map_err(|e| DbError::Internal(format!("json encode: {e}"))) }
pub fn dec_json<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> { serde_json::from_slice(raw).map_err(|e| DbError::Corruption(format!("json decode: {e}"))) }
