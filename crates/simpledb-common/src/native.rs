//! Wire and bootstrap contracts for new fused clusters. Live membership is stored in Raft.
use crate::codec::{encode_datum_memcomparable, partition_hash_fmix64};
use crate::{Collation, DataType, Datum, DbError, DbResult, Decimal};
use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    cmp::Ordering,
    collections::{BTreeMap, BTreeSet},
    path::{Component, Path},
};
use uuid::Uuid;

pub const META: u64 = 1;
pub const DEFAULT_VOTERS: usize = 3;
pub const HEADER_CLUSTER: &str = "x-db-cluster-uuid";
pub const HEADER_GENERATION: &str = "x-db-generation";
pub const GENERATION_MISMATCH: &str = "GENERATION_MISMATCH";

fn default_voters() -> usize {
    DEFAULT_VOTERS
}

fn is_default_voters(voters: &usize) -> bool {
    *voters == DEFAULT_VOTERS
}

/// Validate that a Raft voter count is one of the supported odd replication factors (`1`, `3`, `5`).
pub fn validate_voters(voters: usize) -> DbResult<usize> {
    match voters {
        1 | 3 | 5 => Ok(voters),
        _ => Err(invalid(format!(
            "unsupported Raft voter count {voters}; expected 1, 3, or 5"
        ))),
    }
}

/// Minimum quorum size for a Raft group with `voters` voting members (`voters / 2 + 1`).
#[inline]
pub const fn quorum(voters: usize) -> usize {
    voters / 2 + 1
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Identity {
    pub cluster_uuid: Uuid,
    pub generation: u64,
}

impl Identity {
    pub fn successor(self) -> DbResult<Self> {
        let generation = self
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("generation exhausted"))?;
        Ok(Self { generation, ..self })
    }

    pub fn matches(self, cluster: Option<&str>, generation: Option<&str>) -> bool {
        cluster.and_then(|c| c.parse().ok()) == Some(self.cluster_uuid)
            && generation.and_then(|g| g.parse().ok()) == Some(self.generation)
    }
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mode {
    #[default]
    Balanced,
    Strict,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Placement {
    #[default]
    PreferZone,
    RequireThreeZones,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Backup {
    pub root: String,
    #[serde(default)]
    pub mode: Mode,
    #[serde(default = "default_interval")]
    pub interval_ms: u64,
    #[serde(default = "default_debt")]
    pub max_unprotected_bytes: u64,
    #[serde(default = "default_reserve")]
    pub reserve_disk_bytes: u64,
}
fn default_interval() -> u64 {
    200
}
fn default_debt() -> u64 {
    8 << 30
}
fn default_reserve() -> u64 {
    1 << 30
}
fn yes() -> bool {
    true
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Node {
    pub id: u64,
    pub store_id: Uuid,
    /// Stable physical host identity, independent of container or listener address.
    pub host: String,
    #[serde(default)]
    pub zone: Option<String>,
    pub sql: String,
    pub internal: String,
    /// SHA-256 of this member's leaf DER, bound to both directions of peer mTLS.
    #[serde(default)]
    pub peer_cert_sha256: Option<[u8; 32]>,
    #[serde(default = "yes")]
    pub meta: bool,
    #[serde(default = "yes")]
    pub data: bool,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scheduling {
    pub offline_grace_ms: u64,
    pub recovery_bytes_per_sec: u64,
    pub stable_ms: u64,
    pub cooldown_ms: u64,
    pub min_improvement_percent: u64,
    pub transfer_timeout_ms: u64,
}
impl Default for Scheduling {
    fn default() -> Self {
        Self {
            offline_grace_ms: 60_000,
            recovery_bytes_per_sec: 64 << 20,
            stable_ms: 120_000,
            cooldown_ms: 600_000,
            min_improvement_percent: 15,
            transfer_timeout_ms: 10_000,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterSpec {
    pub identity: Identity,
    pub bootstrap_id: Uuid,
    /// Raft replication factor per group (`1`, `3`, or `5`; defaults to `3` for backward compatibility).
    #[serde(default = "default_voters", skip_serializing_if = "is_default_voters")]
    pub voters: usize,
    #[serde(default)]
    pub placement: Placement,
    #[serde(default)]
    pub scheduling: Scheduling,
    pub dr: Backup,
    pub nodes: Vec<Node>,
    /// Only bootstrap voters use their node ID as their peer ID.
    pub meta: Vec<u64>,
    pub streams: BTreeMap<String, Vec<u64>>,
    pub default_cell: String,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Group {
    pub id: u64,
    pub uuid: Uuid,
    pub name: String,
    pub voters: Vec<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, Serialize, Deserialize)]
pub struct Position {
    pub group: Uuid,
    pub index: u64,
    pub term: u64,
}

/// A durable state-machine response can drive the next 2PC step, never a Strict client ACK.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Applied {
    pub identity: Identity,
    pub position: Position,
    pub digest: [u8; 32],
    pub round: u64,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Published {
    pub identity: Identity,
    pub sequence: u64,
    pub manifest: [u8; 32],
    pub round: u64,
    /// A Strict delta covers business positions in the open round, without advancing safe time.
    pub strict_delta: bool,
    pub through: BTreeMap<Uuid, u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ClockGuard {
    pub identity: Identity,
    pub revision: u64,
    pub exclusive: u64,
}
impl ClockGuard {
    /// Even timestamps are allocated by M. Leave room for an odd commit and the
    /// next even timestamp. Never clamp a client-supplied timestamp.
    pub fn next_commit(self, observed: u64) -> DbResult<u64> {
        let commit = observed
            .checked_add(1)
            .ok_or_else(|| invalid("TSO overflow"))?
            | 1;
        if self.revision == 0
            || commit
                .checked_add(1)
                .is_none_or(|next| next >= self.exclusive)
        {
            return Err(DbError::ServerBusy(
                "protected timestamp window exhausted".into(),
            ));
        }
        Ok(commit)
    }
    pub fn read_reserve(self, observed: u64) -> DbResult<u64> {
        self.next_commit(observed)?;
        let wanted = observed.saturating_add(60_000u64 << crate::timestamp::TSO_LOGICAL_BITS);
        let max = (self.exclusive.saturating_sub(3)) & !1;
        let floor = wanted.min(max).max(observed);
        self.next_commit(floor)?;
        Ok(floor)
    }
}

/// Immutable version of an object. Names are never recycled after a deletion grant.
#[derive(Clone, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct ObjectVersion {
    pub owner: Uuid,
    pub path: String,
    pub digest: [u8; 32],
    pub bytes: u64,
}
impl ObjectVersion {
    pub fn check(&self, data: &[u8]) -> DbResult<()> {
        if data.len() as u64 != self.bytes || <[u8; 32]>::from(Sha256::digest(data)) != self.digest
        {
            return Err(DbError::Corruption(format!(
                "object verification failed for {}",
                self.path
            )));
        }
        Ok(())
    }
}

/// Compact column type & collation tag used by proxy/client route hints to coerce & normalize
/// query parameters/literals identically to the server's `PartitionSpec::route_values`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteKeyType {
    Int64,
    UInt64,
    /// String column normalized using the given MySQL collation ID (`0` / unknown => `utf8mb4_bin`).
    String {
        #[serde(default)]
        collation_id: u16,
    },
    Bytes,
    Date,
    Timestamp,
    Decimal,
    Bool,
}

impl RouteKeyType {
    /// Map a catalog `DataType` + `Collation` to a proxy-routable `RouteKeyType`, or `None` if
    /// the column type is not supported for direct proxy partition routing.
    pub fn from_data_type(dt: &DataType, collation: Collation) -> Option<Self> {
        match dt {
            DataType::TinyInt
            | DataType::SmallInt
            | DataType::MediumInt
            | DataType::Int
            | DataType::BigInt
            | DataType::UnsignedTinyInt
            | DataType::UnsignedSmallInt
            | DataType::UnsignedMediumInt
            | DataType::UnsignedInt
            | DataType::Year => Some(Self::Int64),
            DataType::UnsignedBigInt => Some(Self::UInt64),
            DataType::Varchar(_) | DataType::Text => Some(Self::String {
                collation_id: collation.id(),
            }),
            DataType::Binary(_) | DataType::Varbinary(_) | DataType::Blob => Some(Self::Bytes),
            DataType::Date => Some(Self::Date),
            DataType::Timestamp
            | DataType::TimestampFsp(_)
            | DataType::DateTime
            | DataType::DateTimeFsp(_) => Some(Self::Timestamp),
            DataType::Decimal { precision, .. } if *precision <= 28 => Some(Self::Decimal),
            DataType::Boolean => Some(Self::Bool),
            _ => None,
        }
    }

    /// Coerce and collation-normalize a raw `Datum` (from binary params or SQL literals) into the
    /// canonical `Datum` form expected by `encode_datum_memcomparable` and `PartitionSpec::route_values`.
    pub fn coerce_datum(&self, d: &Datum) -> Option<Datum> {
        if matches!(d, Datum::Null) {
            return Some(Datum::Null);
        }
        match self {
            Self::Int64 => match d {
                Datum::Int64(v) => Some(Datum::Int64(*v)),
                Datum::UInt64(u) => i64::try_from(*u).ok().map(Datum::Int64),
                Datum::Bool(b) => Some(Datum::Int64(i64::from(*b))),
                Datum::String(s) => s.trim().parse::<i64>().ok().map(Datum::Int64),
                _ => None,
            },
            Self::UInt64 => match d {
                Datum::UInt64(u) => Some(Datum::UInt64(*u)),
                Datum::Int64(v) => u64::try_from(*v).ok().map(Datum::UInt64),
                Datum::Bool(b) => Some(Datum::UInt64(u64::from(*b))),
                Datum::String(s) => s.trim().parse::<u64>().ok().map(Datum::UInt64),
                _ => None,
            },
            Self::String { collation_id } => {
                let col = Collation::from_id(*collation_id).unwrap_or(Collation::Utf8mb4Bin);
                match d {
                    Datum::String(s) | Datum::Enum(_, s) => {
                        Some(crate::collation::normalize_str_datum(s, col))
                    }
                    Datum::Bytes(b) if !col.normalizes_keys() => {
                        std::str::from_utf8(b)
                            .ok()
                            .map(|s| crate::collation::normalize_str_datum(s, col))
                    }
                    _ => None,
                }
            }
            Self::Bytes => match d {
                Datum::Bytes(b) => Some(Datum::Bytes(b.clone())),
                Datum::String(s) => Some(Datum::Bytes(Bytes::copy_from_slice(s.as_bytes()))),
                _ => None,
            },
            Self::Date => match d {
                Datum::Date(days) => Some(Datum::Date(*days)),
                Datum::String(s) => crate::types::parse_date_str(s).ok().map(Datum::Date),
                _ => None,
            },
            Self::Timestamp => match d {
                Datum::Timestamp(us) => Some(Datum::Timestamp(*us)),
                Datum::Date(days) => i64::from(*days)
                    .checked_mul(86_400_000_000)
                    .map(Datum::Timestamp),
                Datum::String(s) => crate::types::parse_timestamp_str(s)
                    .ok()
                    .map(Datum::Timestamp),
                _ => None,
            },
            Self::Decimal => match d {
                Datum::Decimal(v) => Some(Datum::Decimal(*v)),
                Datum::Int64(v) => Some(Datum::Decimal(Decimal::from(*v))),
                Datum::UInt64(u) => Some(Datum::Decimal(Decimal::from(*u))),
                Datum::String(s) => Decimal::from_str_exact(s.trim()).ok().map(Datum::Decimal),
                _ => None,
            },
            Self::Bool => match d {
                Datum::Bool(b) => Some(Datum::Bool(*b)),
                Datum::Int64(v) => Some(Datum::Bool(*v != 0)),
                Datum::UInt64(u) => Some(Datum::Bool(*u != 0)),
                _ => None,
            },
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteStrategyHint {
    Hash {
        algo_mod_int: bool,
        num_partitions: u32,
    },
    Range {
        /// Ascending `(upper_bound_exclusive, partition_id)` for integer RANGE bounds.
        bounds: Vec<(i64, u32)>,
        max_partition: Option<u32>,
    },
    /// Multi-type / composite HASH or KEY partitioning using `partition_hash_fmix64` over
    /// memcomparable-encoded key values (or integer modulo when `algo_mod_int && arity == 1`).
    HashMulti {
        #[serde(default)]
        columns: Vec<String>,
        #[serde(default)]
        col_types: Vec<RouteKeyType>,
        #[serde(default)]
        algo_mod_int: bool,
        num_partitions: u32,
    },
    /// Multi-type / composite RANGE or RANGE COLUMNS partitioning using ascending memcomparable
    /// byte upper bounds (`encode_datum_memcomparable`). Each column bound is `Some(bytes)` or
    /// `None` for `MAXVALUE`, faithfully modeling partial composite `MAXVALUE` tuples.
    RangeBytes {
        #[serde(default)]
        columns: Vec<String>,
        #[serde(default)]
        col_types: Vec<RouteKeyType>,
        /// Ascending `(upper_bound_exclusive_per_column, partition_id)`.
        bounds: Vec<(Vec<Option<Vec<u8>>>, u32)>,
        #[serde(default)]
        max_partition: Option<u32>,
    },
    /// Exact-match multi-type / composite LIST or LIST COLUMNS partitioning using sorted
    /// memcomparable-encoded tuple keys (`encode_route_tuple_bytes`).
    ListBytes {
        #[serde(default)]
        columns: Vec<String>,
        #[serde(default)]
        col_types: Vec<RouteKeyType>,
        /// Ascending `(encoded_tuple_bytes, partition_id)` pairs.
        entries: Vec<(Vec<u8>, u32)>,
        #[serde(default)]
        default_partition: Option<u32>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableRouteHint {
    pub db: String,
    pub table: String,
    pub col: String,
    #[serde(default)]
    pub unsigned_bigint: bool,
    pub strategy: RouteStrategyHint,
    pub placements: Vec<(u32, String)>,
}

impl TableRouteHint {
    /// Effective partition column names (supports both legacy single-column `col` and
    /// multi-column `HashMulti`/`RangeBytes`/`ListBytes` variants).
    pub fn effective_columns(&self) -> Vec<&str> {
        match &self.strategy {
            RouteStrategyHint::HashMulti { columns, .. }
            | RouteStrategyHint::RangeBytes { columns, .. }
            | RouteStrategyHint::ListBytes { columns, .. }
                if !columns.is_empty() =>
            {
                columns.iter().map(String::as_str).collect()
            }
            _ => vec![self.col.as_str()],
        }
    }

    /// Effective partition column key types (falls back to `Int64`/`UInt64` from `unsigned_bigint`).
    pub fn effective_col_types(&self) -> Vec<RouteKeyType> {
        match &self.strategy {
            RouteStrategyHint::HashMulti { col_types, .. }
            | RouteStrategyHint::RangeBytes { col_types, .. }
            | RouteStrategyHint::ListBytes { col_types, .. }
                if !col_types.is_empty() =>
            {
                col_types.clone()
            }
            _ => vec![if self.unsigned_bigint {
                RouteKeyType::UInt64
            } else {
                RouteKeyType::Int64
            }],
        }
    }

    /// Resolve the partition ID for a partition-key value tuple using `partition_for_hint`.
    pub fn partition_for_values(&self, values: &[Datum]) -> Option<u32> {
        partition_for_hint(self, values)
    }
}

/// Encode a single already-coerced datum into memcomparable route bytes.
pub fn encode_route_datum_bytes(d: &Datum) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(16);
    encode_datum_memcomparable(d, &mut buf);
    buf.to_vec()
}

/// Encode a slice of already-coerced datums into a single concatenated memcomparable key.
pub fn encode_route_tuple_bytes(vals: &[Datum]) -> Vec<u8> {
    let mut buf = BytesMut::with_capacity(vals.len() * 16);
    for v in vals {
        encode_datum_memcomparable(v, &mut buf);
    }
    buf.to_vec()
}

fn cmp_encoded_tuple_vs_upper(vals: &[Vec<u8>], upper: &[Option<Vec<u8>>]) -> Ordering {
    for (v, u) in vals.iter().zip(upper.iter()) {
        let ord = match u {
            None => Ordering::Less, // every concrete datum (including NULL) < MAXVALUE
            Some(ub) => v.as_slice().cmp(ub.as_slice()),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    vals.len().cmp(&upper.len())
}

fn cmp_single_bytes_vs_upper(val: &[u8], upper: Option<&Option<Vec<u8>>>) -> Ordering {
    match upper {
        None | Some(None) => Ordering::Less,
        Some(Some(ub)) => val.cmp(ub.as_slice()),
    }
}

fn coerce_tuple(hint: &TableRouteHint, values: &[Datum], col_types: &[RouteKeyType]) -> Option<Vec<Datum>> {
    if !col_types.is_empty() {
        if col_types.len() != values.len() {
            return None;
        }
        values
            .iter()
            .zip(col_types.iter())
            .map(|(v, kt)| kt.coerce_datum(v))
            .collect()
    } else if values.len() == 1 {
        let kt = if hint.unsigned_bigint {
            RouteKeyType::UInt64
        } else {
            RouteKeyType::Int64
        };
        Some(vec![kt.coerce_datum(&values[0])?])
    } else {
        Some(values.to_vec())
    }
}

/// Resolve the target partition ID for a partition-key value tuple against a [`TableRouteHint`].
/// Shared between server and proxy so HASH, KEY, RANGE, RANGE COLUMNS, and LIST routing stay
/// 100% consistent across all data types and composite keys.
pub fn partition_for_hint(hint: &TableRouteHint, values: &[Datum]) -> Option<u32> {
    match &hint.strategy {
        RouteStrategyHint::Hash {
            algo_mod_int,
            num_partitions,
        } => {
            let n = *num_partitions;
            if n == 0 || values.len() != 1 {
                return None;
            }
            let kt = if hint.unsigned_bigint {
                RouteKeyType::UInt64
            } else {
                RouteKeyType::Int64
            };
            let coerced = kt.coerce_datum(&values[0])?;
            if *algo_mod_int {
                match coerced {
                    Datum::UInt64(u) => return Some((u % u64::from(n)) as u32),
                    Datum::Int64(v) => return Some(v.rem_euclid(i64::from(n)) as u32),
                    _ => {}
                }
            }
            let mut buf = BytesMut::with_capacity(16);
            encode_datum_memcomparable(&coerced, &mut buf);
            Some((partition_hash_fmix64(&buf) % u64::from(n)) as u32)
        }
        RouteStrategyHint::Range {
            bounds,
            max_partition,
        } => {
            if values.len() != 1 {
                return None;
            }
            if values[0].is_null() {
                return bounds.first().map(|&(_, pid)| pid).or(*max_partition);
            }
            let Datum::Int64(key) = RouteKeyType::Int64.coerce_datum(&values[0])? else {
                return None;
            };
            let idx = bounds.partition_point(|&(ub, _)| ub <= key);
            bounds
                .get(idx)
                .map(|&(_, pid)| pid)
                .or(*max_partition)
        }
        RouteStrategyHint::HashMulti {
            columns,
            col_types,
            algo_mod_int,
            num_partitions,
        } => {
            let n = *num_partitions;
            let arity = if columns.is_empty() { 1 } else { columns.len() };
            if n == 0 || values.len() != arity {
                return None;
            }
            let coerced = coerce_tuple(hint, values, col_types)?;
            if *algo_mod_int && arity == 1 {
                match &coerced[0] {
                    Datum::UInt64(u) => return Some((*u % u64::from(n)) as u32),
                    Datum::Int64(v) => return Some(v.rem_euclid(i64::from(n)) as u32),
                    _ => {}
                }
            }
            let mut buf = BytesMut::with_capacity(arity * 16);
            for d in &coerced {
                encode_datum_memcomparable(d, &mut buf);
            }
            Some((partition_hash_fmix64(&buf) % u64::from(n)) as u32)
        }
        RouteStrategyHint::RangeBytes {
            columns,
            col_types,
            bounds,
            max_partition,
        } => {
            let arity = if columns.is_empty() { 1 } else { columns.len() };
            if values.len() != arity {
                return None;
            }
            let coerced = coerce_tuple(hint, values, col_types)?;
            let encoded: Vec<Vec<u8>> = coerced.iter().map(encode_route_datum_bytes).collect();
            let idx = bounds.partition_point(|(ub, _)| {
                cmp_encoded_tuple_vs_upper(&encoded, ub).is_ge()
            });
            bounds
                .get(idx)
                .map(|&(_, pid)| pid)
                .or(*max_partition)
        }
        RouteStrategyHint::ListBytes {
            columns,
            col_types,
            entries,
            default_partition,
        } => {
            let arity = if columns.is_empty() { 1 } else { columns.len() };
            if values.len() != arity {
                return None;
            }
            let coerced = coerce_tuple(hint, values, col_types)?;
            let key = encode_route_tuple_bytes(&coerced);
            if let Ok(idx) = entries.binary_search_by(|(k, _)| k.as_slice().cmp(key.as_slice())) {
                Some(entries[idx].1)
            } else {
                *default_partition
            }
        }
    }
}

/// Resolve the partition IDs covered by a bounded single-column range predicate.
/// Returns `Some(pids)` when non-empty and routable (every covered partition ID in ascending
/// partition order), or `None` if empty/invalid/unsupported.
pub fn partition_range_ids_for_hint(
    hint: &TableRouteHint,
    lo: &Datum,
    lo_inclusive: bool,
    hi: &Datum,
    hi_inclusive: bool,
) -> Option<Vec<u32>> {
    if lo.is_null() || hi.is_null() {
        return None;
    }
    match &hint.strategy {
        RouteStrategyHint::Range {
            bounds,
            max_partition,
        } => {
            let Datum::Int64(lo_raw) = RouteKeyType::Int64.coerce_datum(lo)? else {
                return None;
            };
            let Datum::Int64(hi_raw) = RouteKeyType::Int64.coerce_datum(hi)? else {
                return None;
            };
            let lo_eff = if lo_inclusive {
                lo_raw
            } else {
                lo_raw.checked_add(1)?
            };
            let hi_eff = if hi_inclusive {
                hi_raw
            } else {
                hi_raw.checked_sub(1)?
            };
            if lo_eff > hi_eff {
                return None;
            }
            let idx_lo = bounds.partition_point(|&(ub, _)| ub <= lo_eff);
            let idx_hi = bounds.partition_point(|&(ub, _)| ub <= hi_eff);
            if idx_lo > idx_hi {
                return None;
            }
            let mut pids = Vec::with_capacity(idx_hi - idx_lo + 1);
            for idx in idx_lo..=idx_hi {
                let pid = bounds.get(idx).map(|&(_, p)| p).or(*max_partition)?;
                pids.push(pid);
            }
            Some(pids)
        }
        RouteStrategyHint::RangeBytes {
            columns,
            col_types,
            bounds,
            max_partition,
        } => {
            if columns.len() > 1 {
                return None;
            }
            let kt = col_types.first().cloned().unwrap_or(if hint.unsigned_bigint {
                RouteKeyType::UInt64
            } else {
                RouteKeyType::Int64
            });
            let c_lo = kt.coerce_datum(lo)?;
            let c_hi = kt.coerce_datum(hi)?;
            let lo_bytes = encode_route_datum_bytes(&c_lo);
            let hi_bytes = encode_route_datum_bytes(&c_hi);
            let non_empty = if lo_inclusive && hi_inclusive {
                lo_bytes <= hi_bytes
            } else {
                lo_bytes < hi_bytes
            };
            if !non_empty {
                return None;
            }
            // Tighten exclusive lower bound by +1 for discrete scalar types so e.g. `id > 999`
            // starts cleanly at `1000` instead of conservatively including `< 1000`.
            let lo_eff_bytes = if lo_inclusive {
                lo_bytes
            } else {
                match &c_lo {
                    Datum::Int64(v) => encode_route_datum_bytes(&Datum::Int64(v.checked_add(1)?)),
                    Datum::UInt64(u) => encode_route_datum_bytes(&Datum::UInt64(u.checked_add(1)?)),
                    Datum::Date(d) => encode_route_datum_bytes(&Datum::Date(d.checked_add(1)?)),
                    Datum::Timestamp(t) => {
                        encode_route_datum_bytes(&Datum::Timestamp(t.checked_add(1)?))
                    }
                    _ => lo_bytes,
                }
            };
            let idx_lo = bounds
                .partition_point(|(ub, _)| cmp_single_bytes_vs_upper(&lo_eff_bytes, ub.first()).is_ge());
            let idx_hi = if hi_inclusive {
                bounds.partition_point(|(ub, _)| {
                    cmp_single_bytes_vs_upper(&hi_bytes, ub.first()).is_ge()
                })
            } else {
                bounds.partition_point(|(ub, _)| {
                    cmp_single_bytes_vs_upper(&hi_bytes, ub.first()).is_gt()
                })
            };
            if idx_lo > idx_hi {
                return None;
            }
            let mut pids = Vec::with_capacity(idx_hi - idx_lo + 1);
            for idx in idx_lo..=idx_hi {
                let pid = bounds.get(idx).map(|&(_, p)| p).or(*max_partition)?;
                pids.push(pid);
            }
            Some(pids)
        }
        RouteStrategyHint::Hash { .. }
        | RouteStrategyHint::HashMulti { .. }
        | RouteStrategyHint::ListBytes { .. } => {
            // Degenerate single-point range (`BETWEEN x AND x`) routes on any single-column strategy.
            if !lo_inclusive || !hi_inclusive || hint.effective_columns().len() != 1 {
                return None;
            }
            let kt = hint.effective_col_types().into_iter().next()?;
            let c_lo = kt.coerce_datum(lo)?;
            let c_hi = kt.coerce_datum(hi)?;
            if encode_route_datum_bytes(&c_lo) == encode_route_datum_bytes(&c_hi) {
                Some(vec![partition_for_hint(hint, &[c_lo])?])
            } else {
                None
            }
        }
    }
}

/// Lossless JSON/binary serde helper for `Datum` literals embedded inside [`RouteKeySlot`].
mod route_datum_serde {
    use crate::{Datum, Decimal};
    use bytes::Bytes;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Serialize, Deserialize)]
    #[serde(tag = "t", content = "v")]
    enum TaggedDatum {
        Null,
        Bool(bool),
        Int64(i64),
        UInt64(u64),
        String(String),
        Bytes(Vec<u8>),
        Date(i32),
        Timestamp(i64),
        Decimal(String),
    }

    pub fn serialize<S: Serializer>(d: &Datum, s: S) -> Result<S::Ok, S::Error> {
        let tagged = match d {
            Datum::Null => TaggedDatum::Null,
            Datum::Bool(b) => TaggedDatum::Bool(*b),
            Datum::Int64(v) => TaggedDatum::Int64(*v),
            Datum::UInt64(u) => TaggedDatum::UInt64(*u),
            Datum::String(st) | Datum::Enum(_, st) => TaggedDatum::String(st.clone()),
            Datum::Bytes(b) => TaggedDatum::Bytes(b.to_vec()),
            Datum::Date(days) => TaggedDatum::Date(*days),
            Datum::Timestamp(us) => TaggedDatum::Timestamp(*us),
            Datum::Decimal(dec) => TaggedDatum::Decimal(dec.to_string()),
            other => TaggedDatum::String(other.to_string_lossy().unwrap_or_default()),
        };
        tagged.serialize(s)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Datum, D::Error> {
        match TaggedDatum::deserialize(d)? {
            TaggedDatum::Null => Ok(Datum::Null),
            TaggedDatum::Bool(b) => Ok(Datum::Bool(b)),
            TaggedDatum::Int64(v) => Ok(Datum::Int64(v)),
            TaggedDatum::UInt64(u) => Ok(Datum::UInt64(u)),
            TaggedDatum::String(s) => Ok(Datum::String(s)),
            TaggedDatum::Bytes(b) => Ok(Datum::Bytes(Bytes::from(b))),
            TaggedDatum::Date(days) => Ok(Datum::Date(days)),
            TaggedDatum::Timestamp(us) => Ok(Datum::Timestamp(us)),
            TaggedDatum::Decimal(s) => Decimal::from_str_exact(&s)
                .map(Datum::Decimal)
                .map_err(serde::de::Error::custom),
        }
    }
}

/// A single key input inside an AST-bound [`RouteTemplate`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum RouteKeySlot {
    /// 0-based positional placeholder index into the executed statement's `params` slice.
    Param(usize),
    /// Constant literal bound directly from the parsed AST.
    Literal(#[serde(with = "route_datum_serde")] Datum),
}

/// Routing shape captured from a prepared statement's AST & bound table schema.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RouteTemplateKind {
    /// Exact single partition-key tuple (`key_slots.len() == columns.len()`).
    Point,
    /// Multiple partition-key tuples of equal `arity` (`IN (...)` or multi-row `INSERT`).
    /// Routes directly iff every tuple maps to the exact same cell.
    SameCellMultiPoint { arity: usize },
    /// Bounded single-column range (`key_slots == [lo, hi]`).
    /// Routes directly iff all covered partitions reside on the exact same cell.
    Range {
        lo_inclusive: bool,
        hi_inclusive: bool,
    },
}

/// AST-bound partition routing template returned by `POST /v1/prepare` so proxies can resolve
/// `COM_STMT_EXECUTE` partition leaders in O(1) directly from binary parameters without
/// re-parsing SQL.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RouteTemplate {
    pub db: String,
    pub table: String,
    /// Lowercase partition-column names corresponding to each tuple slot.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub columns: Vec<String>,
    pub kind: RouteTemplateKind,
    pub key_slots: Vec<RouteKeySlot>,
}

/// Lightweight per-tenant partition & Raft-leader routing hints for client proxies.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RouteHints {
    pub catalog_version: u64,
    pub nodes: BTreeMap<u64, String>,
    pub cell_leaders: BTreeMap<String, u64>,
    pub tables: Vec<TableRouteHint>,
}

fn invalid(reason: impl Into<String>) -> DbError {
    DbError::SemanticError(reason.into())
}
fn valid_label(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 128
        && !matches!(s, "." | "..")
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_' | b'.'))
}

fn endpoint(s: &str) -> DbResult<String> {
    let url = url::Url::parse(s).map_err(|_| invalid("invalid advertised URL"))?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || url.port_or_known_default().is_none_or(|p| p == 0)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || url
            .host_str()
            .is_some_and(|host| matches!(host, "0.0.0.0" | "[::]"))
    {
        return Err(invalid(
            "expected an HTTP(S) origin with a routable host, no credentials or path",
        ));
    }
    Ok(url.origin().ascii_serialization())
}

impl Node {
    pub fn validate(&self) -> DbResult<()> {
        if self.id == 0
            || self.store_id.is_nil()
            || !valid_label(&self.host)
            || self.zone.as_ref().is_some_and(|z| !valid_label(z))
        {
            return Err(invalid("invalid node, store, host or zone identity"));
        }
        if self
            .internal
            .split_once("://")
            .is_some_and(|(s, _)| s.eq_ignore_ascii_case("https"))
            != self.peer_cert_sha256.is_some()
            || self.peer_cert_sha256 == Some([0; 32])
        {
            return Err(invalid(
                "HTTPS peers require a pinned client/server leaf certificate",
            ));
        }
        if endpoint(&self.sql)? == endpoint(&self.internal)? {
            return Err(invalid("SQL and internal endpoints must differ"));
        }
        Ok(())
    }
}

impl Placement {
    /// Validate voter role, host independence, and zone spread for a `1`-, `3`-, or `5`-voter group.
    ///
    /// - Every voter must satisfy the required role (`meta` or `data`) and occupy an independent physical host.
    /// - Under `RequireThreeZones`:
    ///   - `voters == 1`: requires 1 distinct host.
    ///   - `voters == 3`: requires all 3 voters in 3 known, distinct zones (max 1 per zone).
    ///   - `voters == 5`: requires all 5 voters in at least 3 known, distinct zones with no single
    ///     zone holding a quorum (`<= 2` voters per zone, i.e. `< voters / 2 + 1`).
    ///
    /// Returns the number of distinct known zones, used to rank otherwise legal placements.
    pub fn check(self, nodes: &[&Node], meta: bool) -> DbResult<usize> {
        let voters = validate_voters(nodes.len())?;
        let mut hosts = BTreeSet::new();
        let mut zone_counts: BTreeMap<String, usize> = BTreeMap::new();
        let mut known_voters = 0usize;
        for n in nodes {
            if !(if meta { n.meta } else { n.data }) {
                return Err(invalid(format!("node {} lacks required role", n.id)));
            }
            if !hosts.insert(n.host.to_ascii_lowercase()) {
                return Err(invalid("group voters must occupy independent hosts"));
            }
            if let Some(z) = &n.zone {
                *zone_counts.entry(z.to_ascii_lowercase()).or_default() += 1;
                known_voters += 1;
            }
        }
        let distinct_zones = zone_counts.len();
        if self == Self::RequireThreeZones && voters >= 3 {
            let min_zones = 3.min(voters);
            let max_per_zone_allowed = quorum(voters) - 1;
            let max_per_zone = zone_counts.values().copied().max().unwrap_or(0);
            if known_voters != voters
                || distinct_zones < min_zones
                || max_per_zone > max_per_zone_allowed
            {
                return Err(invalid(format!(
                    "placement requires all {voters} voters in at least {min_zones} known, distinct zones with at most {max_per_zone_allowed} voters per zone"
                )));
            }
        }
        Ok(distinct_zones)
    }
}

impl ClusterSpec {
    pub fn parse(bytes: &[u8]) -> DbResult<Self> {
        let mut spec: Self = serde_json::from_slice(bytes)
            .map_err(|e| invalid(format!("invalid native cluster manifest: {e}")))?;
        spec.nodes.sort_by_key(|n| n.id);
        for node in &mut spec.nodes {
            node.sql = endpoint(&node.sql)?;
            node.internal = endpoint(&node.internal)?;
        }
        spec.validate()?;
        Ok(spec)
    }

    pub fn validate(&self) -> DbResult<()> {
        let voters = validate_voters(self.voters)?;
        if self.identity.cluster_uuid.is_nil()
            || self.identity.generation == 0
            || self.bootstrap_id.is_nil()
        {
            return Err(invalid(
                "non-zero cluster, generation and bootstrap identifiers required",
            ));
        }
        let meta_nodes = self.nodes.iter().filter(|n| n.meta).count();
        let data_nodes = self.nodes.iter().filter(|n| n.data).count();
        if self.nodes.len() < voters
            || meta_nodes < voters
            || data_nodes < voters
            || self.streams.is_empty()
            || !self.streams.contains_key(&self.default_cell)
        {
            return Err(invalid(format!(
                "need at least {voters} meta/data nodes and a valid default stream"
            )));
        }
        let root = self
            .dr
            .root
            .strip_prefix("s3://")
            .and_then(|s| s.split_once('/'));
        if !root.is_some_and(|(bucket, prefix)| {
            valid_label(bucket) && !prefix.is_empty() && prefix.split('/').all(valid_label)
        }) {
            return Err(invalid(
                "recovery root must be s3://bucket/nonempty-prefix without credentials",
            ));
        }
        if self.scheduling.offline_grace_ms == 0 || self.scheduling.recovery_bytes_per_sec < 1 << 20
        {
            return Err(invalid(
                "repair grace must be positive and recovery budget at least 1 MiB/s",
            ));
        }
        if self.scheduling.stable_ms == 0
            || self.scheduling.cooldown_ms == 0
            || !(1..=100).contains(&self.scheduling.min_improvement_percent)
            || !(1_000..=300_000).contains(&self.scheduling.transfer_timeout_ms)
        {
            return Err(invalid(
                "balance stability and cooldown must be positive, improvement 1..100%, transfer timeout 1..300 s",
            ));
        }
        if self.dr.max_unprotected_bytes == 0
            || self.dr.reserve_disk_bytes == 0
            || self.dr.interval_ms == 0
            || self.dr.interval_ms > 60_000
        {
            return Err(invalid(
                "invalid backup budget or interval (expected 1..60000 ms)",
            ));
        }
        let (mut ids, mut volumes, mut hosts, mut endpoints) = (
            BTreeMap::new(),
            BTreeSet::new(),
            BTreeSet::new(),
            BTreeSet::new(),
        );
        let mut pins = BTreeSet::new();
        for n in &self.nodes {
            n.validate()?;
            if ids.insert(n.id, n).is_some()
                || n.peer_cert_sha256.is_some_and(|pin| !pins.insert(pin))
                || !volumes.insert(n.store_id)
                || !hosts.insert(n.host.to_ascii_lowercase())
                || !endpoints.insert(endpoint(&n.sql)?)
                || !endpoints.insert(endpoint(&n.internal)?)
            {
                return Err(invalid(
                    "duplicate node, certificate, store, host or advertised endpoint",
                ));
            }
        }
        for g in self.groups() {
            if !valid_label(&g.name) || (g.id != META && g.name == "meta") {
                return Err(invalid("invalid or reserved stream name"));
            }
            if g.voters.len() != voters {
                return Err(invalid(format!(
                    "group {} must have exactly {voters} voters, found {}",
                    g.name,
                    g.voters.len()
                )));
            }
            let members = g
                .voters
                .iter()
                .map(|id| {
                    ids.get(id)
                        .copied()
                        .ok_or_else(|| invalid(format!("unknown voter {id} in {}", g.name)))
                })
                .collect::<DbResult<Vec<_>>>()?;
            self.placement.check(&members, g.id == META)?;
        }
        Ok(())
    }

    pub fn node(&self, id: u64) -> DbResult<&Node> {
        self.nodes
            .iter()
            .find(|n| n.id == id)
            .ok_or_else(|| invalid(format!("unknown node {id}")))
    }

    /// The bootstrap layout is immutable. Never derive group IDs again from live membership.
    pub fn groups(&self) -> impl Iterator<Item = Group> + '_ {
        std::iter::once(("meta", self.meta.as_slice()))
            .chain(
                self.streams
                    .iter()
                    .map(|(name, v)| (name.as_str(), v.as_slice())),
            )
            .enumerate()
            .map(|(i, (name, voters))| {
                let mut hash = Sha256::new();
                hash.update(self.identity.cluster_uuid.as_bytes());
                hash.update(self.identity.generation.to_be_bytes());
                hash.update(name.as_bytes());
                let digest: [u8; 32] = hash.finalize().into();
                Group {
                    id: i as u64 + META,
                    uuid: Uuid::from_bytes(digest[..16].try_into().unwrap()),
                    name: name.into(),
                    voters: voters.to_vec(),
                }
            })
    }

    pub fn digest(&self) -> [u8; 32] {
        Sha256::digest(serde_json::to_vec(self).expect("plain bootstrap fields")).into()
    }
    pub fn summary(&self) -> serde_json::Value {
        serde_json::json!({"identity":self.identity,"manifest_digest":hex::encode(self.digest()),
            "voters":self.voters,"mode":self.dr.mode,"placement":self.placement,"scheduling":self.scheduling,"nodes":self.nodes.len(),
            "groups":self.groups().collect::<Vec<_>>()})
    }
}

/// Require private, absolute storage paths. Volume identity and exclusive locks are checked on open.
pub fn validate_store_path(dir: &Path) -> DbResult<()> {
    if !dir.is_absolute()
        || dir.parent().is_none()
        || dir.components().any(|p| matches!(p, Component::ParentDir))
    {
        return Err(invalid("expected an absolute private store directory"));
    }
    Ok(())
}

#[cfg(test)]
mod route_hint_tests {
    use super::*;

    #[test]
    fn legacy_table_route_hint_json_remains_backward_compatible() {
        let legacy_json = r#"{
            "db": "bench",
            "table": "kv",
            "col": "id",
            "strategy": {"Hash": {"algo_mod_int": true, "num_partitions": 4}},
            "placements": [[0, "c0"], [1, "c1"], [2, "c2"], [3, "c3"]]
        }"#;
        let hint: TableRouteHint = serde_json::from_str(legacy_json).unwrap();
        assert!(!hint.unsigned_bigint);
        assert_eq!(hint.effective_columns(), vec!["id"]);
        assert_eq!(hint.effective_col_types(), vec![RouteKeyType::Int64]);
        assert_eq!(partition_for_hint(&hint, &[Datum::Int64(7)]), Some(3));
        assert_eq!(partition_for_hint(&hint, &[Datum::Int64(-1)]), Some(3));
    }

    #[test]
    fn multi_type_and_composite_partition_for_hint_matches_codec() {
        // 1. Case-insensitive VARCHAR HASH (`utf8mb4_general_ci` / `MysqlGeneralCi`)
        let ci_col = Collation::MysqlGeneralCi;
        let str_hint = TableRouteHint {
            db: "app".into(),
            table: "users".into(),
            col: "email".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::HashMulti {
                columns: vec!["email".into()],
                col_types: vec![RouteKeyType::String {
                    collation_id: ci_col.id(),
                }],
                algo_mod_int: false,
                num_partitions: 8,
            },
            placements: (0..8).map(|p| (p, format!("c{}", p % 3))).collect(),
        };
        let p_lower = partition_for_hint(&str_hint, &[Datum::String("alice@example.com".into())]);
        let p_upper = partition_for_hint(&str_hint, &[Datum::String("ALICE@EXAMPLE.COM  ".into())]);
        assert!(p_lower.is_some());
        assert_eq!(p_lower, p_upper, "collation normalization must align hashes");

        // 2. Large UInt64 (> i64::MAX) HASH
        let big_u = u64::MAX - 5;
        let uint_hint = TableRouteHint {
            db: "app".into(),
            table: "tokens".into(),
            col: "tok".into(),
            unsigned_bigint: true,
            strategy: RouteStrategyHint::Hash {
                algo_mod_int: true,
                num_partitions: 7,
            },
            placements: vec![],
        };
        assert_eq!(
            partition_for_hint(&uint_hint, &[Datum::UInt64(big_u)]),
            Some((big_u % 7) as u32)
        );

        // 3. Composite (tenant_id VARCHAR, user_id BIGINT) HASH
        let comp_hint = TableRouteHint {
            db: "app".into(),
            table: "events".into(),
            col: "tenant_id".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::HashMulti {
                columns: vec!["tenant_id".into(), "user_id".into()],
                col_types: vec![
                    RouteKeyType::String {
                        collation_id: Collation::Utf8mb4Bin.id(),
                    },
                    RouteKeyType::Int64,
                ],
                algo_mod_int: false,
                num_partitions: 16,
            },
            placements: vec![],
        };
        let mut expected_buf = BytesMut::new();
        encode_datum_memcomparable(&Datum::String("acme".into()), &mut expected_buf);
        encode_datum_memcomparable(&Datum::Int64(42), &mut expected_buf);
        let expected_pid = (partition_hash_fmix64(&expected_buf) % 16) as u32;
        assert_eq!(
            partition_for_hint(&comp_hint, &[Datum::String("acme".into()), Datum::Int64(42)]),
            Some(expected_pid)
        );
        // Wrong arity returns None safely.
        assert_eq!(
            partition_for_hint(&comp_hint, &[Datum::String("acme".into())]),
            None
        );

        // 4. DATE RangeBytes (point + range bounds with string date coercion)
        let d2024 = crate::types::parse_date_str("2024-01-01").unwrap();
        let d2025 = crate::types::parse_date_str("2025-01-01").unwrap();
        let date_hint = TableRouteHint {
            db: "app".into(),
            table: "logs".into(),
            col: "dt".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::RangeBytes {
                columns: vec!["dt".into()],
                col_types: vec![RouteKeyType::Date],
                bounds: vec![
                    (vec![Some(encode_route_datum_bytes(&Datum::Date(d2024)))], 0),
                    (vec![Some(encode_route_datum_bytes(&Datum::Date(d2025)))], 1),
                ],
                max_partition: Some(2),
            },
            placements: vec![(0, "c0".into()), (1, "c1".into()), (2, "c2".into())],
        };
        assert_eq!(
            partition_for_hint(&date_hint, &[Datum::String("2023-12-31".into())]),
            Some(0)
        );
        assert_eq!(
            partition_for_hint(&date_hint, &[Datum::String("2024-06-15".into())]),
            Some(1)
        );
        assert_eq!(
            partition_for_hint(&date_hint, &[Datum::Date(d2025)]),
            Some(2)
        );
        // [2024-01-01, 2025-01-01) lies strictly inside p1!
        assert_eq!(
            partition_range_ids_for_hint(
                &date_hint,
                &Datum::String("2024-01-01".into()),
                true,
                &Datum::String("2025-01-01".into()),
                false,
            ),
            Some(vec![1])
        );
        // [2024-01-01, 2025-01-01] spans p1 and p2!
        assert_eq!(
            partition_range_ids_for_hint(
                &date_hint,
                &Datum::String("2024-01-01".into()),
                true,
                &Datum::String("2025-01-01".into()),
                true,
            ),
            Some(vec![1, 2])
        );

        // 5. Composite RANGE COLUMNS(a, b) with partial MAXVALUE `(10, MAXVALUE)`
        let rc_hint = TableRouteHint {
            db: "app".into(),
            table: "rc".into(),
            col: "a".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::RangeBytes {
                columns: vec!["a".into(), "b".into()],
                col_types: vec![RouteKeyType::Int64, RouteKeyType::Int64],
                bounds: vec![
                    (
                        vec![
                            Some(encode_route_datum_bytes(&Datum::Int64(10))),
                            Some(encode_route_datum_bytes(&Datum::Int64(5))),
                        ],
                        0,
                    ),
                    (
                        vec![Some(encode_route_datum_bytes(&Datum::Int64(10))), None],
                        1,
                    ),
                ],
                max_partition: Some(2),
            },
            placements: vec![],
        };
        assert_eq!(
            partition_for_hint(&rc_hint, &[Datum::Int64(10), Datum::Int64(4)]),
            Some(0)
        );
        assert_eq!(
            partition_for_hint(&rc_hint, &[Datum::Int64(10), Datum::Int64(5)]),
            Some(1)
        );
        assert_eq!(
            partition_for_hint(&rc_hint, &[Datum::Int64(10), Datum::Int64(i64::MAX)]),
            Some(1)
        );
        assert_eq!(
            partition_for_hint(&rc_hint, &[Datum::Int64(11), Datum::Int64(0)]),
            Some(2)
        );

        // 6. Composite LIST COLUMNS(region, tier) with default partition
        let mut entries = vec![
            (
                encode_route_tuple_bytes(&[Datum::String("us".into()), Datum::Int64(1)]),
                0,
            ),
            (
                encode_route_tuple_bytes(&[Datum::String("eu".into()), Datum::Int64(2)]),
                1,
            ),
        ];
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        let list_hint = TableRouteHint {
            db: "app".into(),
            table: "tenants".into(),
            col: "region".into(),
            unsigned_bigint: false,
            strategy: RouteStrategyHint::ListBytes {
                columns: vec!["region".into(), "tier".into()],
                col_types: vec![
                    RouteKeyType::String {
                        collation_id: Collation::Utf8mb4Bin.id(),
                    },
                    RouteKeyType::Int64,
                ],
                entries,
                default_partition: Some(2),
            },
            placements: vec![],
        };
        assert_eq!(
            partition_for_hint(&list_hint, &[Datum::String("us".into()), Datum::Int64(1)]),
            Some(0)
        );
        assert_eq!(
            partition_for_hint(&list_hint, &[Datum::String("ap".into()), Datum::Int64(9)]),
            Some(2)
        );
    }

    #[test]
    fn route_template_json_roundtrip_preserves_all_datum_variants() {
        let tpl = RouteTemplate {
            db: "app".into(),
            table: "orders".into(),
            columns: vec!["tenant".into(), "dt".into(), "seq".into()],
            kind: RouteTemplateKind::Point,
            key_slots: vec![
                RouteKeySlot::Literal(Datum::String("acme".into())),
                RouteKeySlot::Literal(Datum::Date(19_723)),
                RouteKeySlot::Literal(Datum::UInt64(u64::MAX - 1)),
                RouteKeySlot::Literal(Datum::Timestamp(1_700_000_000_123_456)),
                RouteKeySlot::Literal(Datum::Bytes(Bytes::from_static(&[0xDE, 0xAD]))),
                RouteKeySlot::Literal(Datum::Decimal(Decimal::from_str_exact("12.34").unwrap())),
                RouteKeySlot::Param(2),
            ],
        };
        let raw = serde_json::to_string(&tpl).unwrap();
        let dec: RouteTemplate = serde_json::from_str(&raw).unwrap();
        assert_eq!(dec, tpl);
    }
}
