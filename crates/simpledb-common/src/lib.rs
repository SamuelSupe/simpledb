macro_rules! impl_ord_by {
    (@ord $ty:ty, |$a:ident, $b:ident| $cmp:expr) => {
        impl PartialOrd for $ty { #[inline] fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(o)) } }
        impl Ord for $ty { #[inline] fn cmp(&self, $b: &Self) -> std::cmp::Ordering { let $a = self; $cmp } }
    }; ($ty:ty, |$a:ident, $b:ident| $cmp:expr) => {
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
macro_rules! const_u8 { ($v:vis $($n:ident = $x:expr),* $(,)?) => { $($v const $n: u8 = $x;)* }; }
macro_rules! ensure { ($c:expr => $e:expr) => { if !$c { return Err($e); } }; ($c:expr, $e:expr) => { if !$c { return Err($e); } }; }
pub(crate) use impl_ord_by;
pub mod cgroup;
pub mod codec;
pub mod collation;
pub mod config;
pub mod error;
pub mod isolation;
pub mod json_schema;
pub mod jsonb;
pub mod native;
pub mod observability;
pub mod sql_lex;
pub mod timestamp;
pub mod types;
pub mod tz;
pub use codec::{DATA_TAG_MVCC_DATA, DATA_TAG_MVCC_LOCK, DATA_TAG_MVCC_WRITE};
pub use error::{DbError, DbResult, ERROR_KIND_GENERATION_MISMATCH};
pub use isolation::{ConflictRule, IsolationPolicy, IsolationRules, ReadKind, ReadVersion};
pub use rust_decimal::Decimal;
use std::time::{SystemTime, UNIX_EPOCH};
pub use timestamp::GlobalTs;
pub use types::{
    ApiKeyRole, Collation, ColumnFlags, ColumnMeta, DEFAULT_DATABASE, DEFAULT_TENANT_ID,
    DEFAULT_TENANT_SLUG, DataType, DatabaseId, Datum, Durability, Epoch, IndexId, IsolationLevel,
    Lsn, MAX_TIME_US, NodeRole, PathId, Privilege, RbacGrant, RbacRole, ReadPreference, Row,
    RowBatch, SqlWarning, TableId, TenantContext, TenantId, TenantQuota, TenantStatus, TxId,
    TxToken, cmp_str_ci, expand_builtin_rbac_role, is_builtin_rbac_role, is_rbac_wildcard,
    mysql_str_to_f64, rbac_pattern_matches,
};
pub use tz::{TimeZoneSpec, local_to_utc_micros, parse_time_zone, utc_to_local_micros};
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
    *s = s.wrapping_add(0x9e3779b97f4a7c15); let z = (*s ^ (*s >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    let z = (z ^ (z >> 27)).wrapping_mul(0x94d049bb133111eb); z ^ (z >> 31)
}
// BUG-56c: length-hiding, compiler-fenced constant-time equality via fixed 32-byte SHA-256 digests.
pub fn const_time_eq(a: &[u8], b: &[u8]) -> bool {
    use sha2::{Digest, Sha256};
    let (da, db) = (Sha256::digest(a), Sha256::digest(b)); let diff = (0..32).fold(0u8, |d, i| d | std::hint::black_box(da[i] ^ db[i]));
    std::hint::black_box(diff == 0) & std::hint::black_box(a.len() == b.len())
}
pub fn enc_json<T: serde::Serialize>(v: &T) -> DbResult<bytes::Bytes> {
    serde_json::to_vec(v).map(Into::into).map_err(|e| DbError::Internal(format!("json encode: {e}")))
}
pub fn dec_json<T: serde::de::DeserializeOwned>(raw: &[u8]) -> DbResult<T> {
    serde_json::from_slice(raw).map_err(|e| DbError::Corruption(format!("json decode: {e}")))
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MemoryArbiterSnapshot {
    pub total_budget_bytes: u64,
    pub cgroup_detected: bool,
    pub block_cache_budget_bytes: u64,
    pub memtable_budget_bytes: u64,
    pub sql_qos_budget_bytes: u64,
    pub memtable_in_use_bytes: u64,
    #[serde(default)]
    pub replica_memtable_in_use_bytes: u64,
    pub sql_qos_in_use_bytes: u64,
}

fn try_reserve_atomic(counter: &std::sync::atomic::AtomicU64, limit: u64, bytes: u64) -> bool {
    use std::sync::atomic::Ordering::{AcqRel, Relaxed};
    counter.try_update(AcqRel, Relaxed, |cur| {
        let next = cur.saturating_add(bytes);
        (next <= limit).then_some(next)
    }).is_ok()
}

fn release_atomic(counter: &std::sync::atomic::AtomicU64, bytes: u64) {
    use std::sync::atomic::Ordering::{AcqRel, Relaxed};
    let _ = counter.try_update(AcqRel, Relaxed, |cur| Some(cur.saturating_sub(bytes)));
}

/// Process-wide cgroup-aware memory budget shared across Block Cache, MemTables, and SQL QoS
/// for all mounted LogStreams on a Multi-LS DataNode.
pub struct GlobalMemoryBudget {
    total_budget_bytes: u64,
    cgroup_detected: bool,
    block_cache_budget_bytes: u64,
    memtable_budget_bytes: u64,
    sql_qos_budget_bytes: u64,
    memtable_in_use: std::sync::atomic::AtomicU64,
    replica_memtable_in_use: std::sync::atomic::AtomicU64,
    sql_qos_in_use: std::sync::atomic::AtomicU64,
    flush_wakers: std::sync::Mutex<Vec<std::sync::Weak<dyn Fn() + Send + Sync>>>,
}

impl GlobalMemoryBudget {
    pub fn detect_cgroup_memory_limit() -> Option<u64> {
        cgroup::memory_limit()
    }
    pub fn new(explicit_limit_bytes: Option<u64>) -> std::sync::Arc<Self> {
        let (total_budget_bytes, cgroup_detected) = match explicit_limit_bytes.filter(|&v| v > 0) {
            Some(v) => (v.max(64 << 20), false),
            None => match Self::detect_cgroup_memory_limit() {
                Some(v) => (v, true),
                None => (4u64 << 30, false),
            },
        };
        let usable = (total_budget_bytes / 5) * 4;
        let block_cache_budget_bytes = ((usable as u128 * 45) / 100) as u64;
        let memtable_budget_bytes = ((usable as u128 * 30) / 100) as u64;
        let sql_qos_budget_bytes = usable.saturating_sub(block_cache_budget_bytes).saturating_sub(memtable_budget_bytes);
        std::sync::Arc::new(Self {
            total_budget_bytes,
            cgroup_detected,
            block_cache_budget_bytes: block_cache_budget_bytes.max(16 << 20),
            memtable_budget_bytes: memtable_budget_bytes.max(16 << 20),
            sql_qos_budget_bytes: sql_qos_budget_bytes.max(16 << 20),
            memtable_in_use: std::sync::atomic::AtomicU64::new(0),
            replica_memtable_in_use: std::sync::atomic::AtomicU64::new(0),
            sql_qos_in_use: std::sync::atomic::AtomicU64::new(0),
            flush_wakers: std::sync::Mutex::new(Vec::new()),
        })
    }
    pub fn register_flush_waker(&self, waker: std::sync::Weak<dyn Fn() + Send + Sync>) {
        if let Ok(mut g) = self.flush_wakers.lock() {
            g.retain(|w| w.strong_count() > 0);
            g.push(waker);
        }
    }
    pub fn notify_memtable_pressure(&self) {
        let live: Vec<std::sync::Arc<dyn Fn() + Send + Sync>> = match self.flush_wakers.lock() {
            Ok(mut g) => {
                let mut out = Vec::with_capacity(g.len());
                g.retain(|w| if let Some(cb) = w.upgrade() { out.push(cb); true } else { false });
                out
            }
            Err(_) => return,
        };
        for cb in live { cb(); }
    }
    pub fn block_cache_budget_bytes(&self) -> u64 { self.block_cache_budget_bytes }
    pub fn memtable_budget_bytes(&self) -> u64 { self.memtable_budget_bytes }
    pub fn sql_qos_budget_bytes(&self) -> u64 { self.sql_qos_budget_bytes }
    pub fn try_reserve_memtable(&self, bytes: u64) -> bool { try_reserve_atomic(&self.memtable_in_use, self.memtable_budget_bytes, bytes) }
    pub fn add_memtable_bytes(&self, bytes: u64) -> u64 {
        self.memtable_in_use.fetch_add(bytes, std::sync::atomic::Ordering::AcqRel).saturating_add(bytes)
    }
    pub fn release_memtable(&self, bytes: u64) { release_atomic(&self.memtable_in_use, bytes) }
    pub fn memtable_in_use_bytes(&self) -> u64 { self.memtable_in_use.load(std::sync::atomic::Ordering::Acquire) }
    /// Track unflushable Replica MemTables separately so replica WAL tails on a mixed DataNode
    /// cannot permanently saturate flushable Primary `memtable_in_use` and deadlock Primary writes.
    pub fn add_replica_memtable_bytes(&self, bytes: u64) -> u64 {
        self.replica_memtable_in_use.fetch_add(bytes, std::sync::atomic::Ordering::AcqRel).saturating_add(bytes)
    }
    pub fn release_replica_memtable(&self, bytes: u64) { release_atomic(&self.replica_memtable_in_use, bytes) }
    pub fn replica_memtable_in_use_bytes(&self) -> u64 { self.replica_memtable_in_use.load(std::sync::atomic::Ordering::Acquire) }
    pub fn memtable_pressure(&self) -> bool { (self.memtable_in_use_bytes() as u128) * 5 >= (self.memtable_budget_bytes as u128) * 4 }
    pub fn memtable_over_budget(&self) -> bool { self.memtable_in_use_bytes() >= self.memtable_budget_bytes }
    pub fn try_reserve_sql(&self, bytes: u64) -> bool { try_reserve_atomic(&self.sql_qos_in_use, self.sql_qos_budget_bytes, bytes) }
    pub fn release_sql(&self, bytes: u64) { release_atomic(&self.sql_qos_in_use, bytes) }
    pub fn sql_qos_in_use_bytes(&self) -> u64 { self.sql_qos_in_use.load(std::sync::atomic::Ordering::Acquire) }
    pub fn snapshot(&self) -> MemoryArbiterSnapshot {
        MemoryArbiterSnapshot {
            total_budget_bytes: self.total_budget_bytes,
            cgroup_detected: self.cgroup_detected,
            block_cache_budget_bytes: self.block_cache_budget_bytes,
            memtable_budget_bytes: self.memtable_budget_bytes,
            sql_qos_budget_bytes: self.sql_qos_budget_bytes,
            memtable_in_use_bytes: self.memtable_in_use.load(std::sync::atomic::Ordering::Relaxed),
            replica_memtable_in_use_bytes: self.replica_memtable_in_use.load(std::sync::atomic::Ordering::Relaxed),
            sql_qos_in_use_bytes: self.sql_qos_in_use.load(std::sync::atomic::Ordering::Relaxed),
        }
    }
}
