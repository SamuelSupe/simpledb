use crate::error::{DbError, DbResult};
use crate::jsonb::{Jsonb, SemanticJsonbRef};
use bigdecimal::BigDecimal;
use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use std::cmp::{Ordering, Reverse};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::num::FpCategory as Fp;
use uuid::Uuid;
pub type TenantId = u64;
pub type DatabaseId = u32;
pub type TableId = u32;
pub type IndexId = u32;
pub type PathId = u32;
pub type Lsn = u64;
pub type Epoch = u64;
pub type TxId = Uuid;
pub type Row = Vec<Datum>;
pub type RowBatch = Vec<Row>;
pub const DEFAULT_TENANT_ID: TenantId = 1;
pub const DEFAULT_TENANT_SLUG: &str = "default";
pub const DEFAULT_DATABASE: &str = "default";
macro_rules! def_enum {
    ($($(@extra $($ex:ident),+)? pub enum $n:ident { $( $(#[$vm:meta])* $v:ident ),* $(,)? })*) => {
        $(#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize $($(, $ex)+)?)]
          #[serde(rename_all = "snake_case")]
          pub enum $n { $( $(#[$vm])* $v ),* })*
    };
}
def_enum! {
    pub enum ApiKeyRole { ReadWrite, ReadOnly }
    pub enum TenantStatus { Active, Suspended, Deleting, MigratingReadOnly }
    @extra Default pub enum IsolationLevel { #[default] RepeatableRead, StrictSnapshot, ReadCommitted }
    @extra Default pub enum Durability { #[default] Sync, Async }
    @extra Default pub enum ReadPreference { #[default] Auto, Primary, Replica, ReplicaPrefer }
    pub enum NodeRole { Primary, Replica, Router }
    @extra Hash pub enum Privilege { Select, Insert, Update, Delete, Ddl, Admin }
    @extra Hash, Default pub enum Collation { #[default] Utf8mb4Bin, Utf8mb4GeneralCi, Utf8mb4UnicodeCi, MysqlGeneralCi, GbkChineseCi, MysqlBin }
}
impl fmt::Display for NodeRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(["primary", "replica", "router"][*self as usize]) }
}
macro_rules! def_struct {
    ($($(#[$m:meta])* @d($($d:ident),*) pub struct $n:ident { $( $(#[$fm:meta])* pub $f:ident : $t:ty $(= $def:expr)? ),* $(,)? })*) => {
        $(#[derive(Debug, Clone, Serialize, Deserialize $(, $d)*)] $(#[$m])*
          pub struct $n { $( $(#[$fm])* pub $f: $t ),* }
          def_struct!(@def $n { $($f $(= $def)?),* });)*
    }; (@def $n:ident { $($f:ident = $def:expr),* }) => { impl Default for $n { fn default() -> Self { Self { $($f: $def),* } } } };
    (@def $n:ident { $($f:ident),* }) => {};
}
def_struct! {
    @d(PartialEq, Eq, Hash) pub struct TxToken { pub cell_id: String, pub writer_epoch: Epoch, pub tx_id: TxId }
    @d(PartialEq, Eq) pub struct RbacGrant { #[serde(default = "default_wc")] pub database: String, #[serde(default = "default_wc")] pub table: String, pub privileges: Vec<Privilege> }
    @d(PartialEq, Eq) pub struct RbacRole { pub name: String, pub grants: Vec<RbacGrant> }
    #[serde(default)] @d(PartialEq, Eq) pub struct TenantQuota { pub max_qps: u32 = 10_000_000, pub max_write_qps: u32 = 5_000_000, pub max_concurrent_queries: u32 = 1024, pub max_active_txns: u32 = 1024, pub max_query_timeout_ms: u64 = 30_000, pub max_scan_rows: u64 = 1_000_000, pub max_storage_bytes: u64 = 100 << 30, pub max_query_memory_bytes: u64 = 64 << 20, pub max_tenant_memory_bytes: u64 = 256 << 20 }
    @d() pub struct TenantContext { pub tenant_id: TenantId, pub tenant_slug: String, pub role: ApiKeyRole, pub quota: TenantQuota, pub migrating_read_only: bool, pub principal: String, pub rbac_roles: Vec<String>, pub grants: Vec<RbacGrant>, pub enforce_rbac: bool, #[serde(default, skip_serializing_if = "Option::is_none")] pub privilege_ceiling: Option<Box<TenantContext>> }
    @d() pub struct ColumnMeta { pub name: String, #[serde(rename = "type")] pub data_type: String }
}
impl TxToken {
    def_fns! {
        pub fn new(cell_id: impl Into<String>, writer_epoch: Epoch, tx_id: TxId) -> Self { Self { cell_id: cell_id.into(), writer_epoch, tx_id } }
        pub fn encode(&self) -> String { format!("{}.{}.{}", self.cell_id, self.writer_epoch, self.tx_id) }
        pub fn decode(raw: &str) -> DbResult<Self> { let bad = |m: &str| DbError::TransactionNotFound(format!("invalid tx token{m}: {raw}")); let mut p = raw.rsplitn(3, '.'); match (p.next(), p.next(), p.next()) { (Some(id), Some(e), Some(c)) if !c.is_empty() => Ok(Self { cell_id: c.into(), writer_epoch: e.parse().map_err(|_| bad(" epoch"))?, tx_id: Uuid::parse_str(id).map_err(|_| bad(" uuid"))? }), _ => Ok(Self { cell_id: DEFAULT_DATABASE.into(), writer_epoch: 0, tx_id: Uuid::parse_str(raw).map_err(|_| bad(""))? }) } }
    }
}
const ALL_PRIVS: [Privilege; 6] = [Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Ddl, Privilege::Admin];
impl RbacGrant {
    def_fns! {
        fn wildcard(n: usize) -> Self { Self { database: "*".into(), table: "*".into(), privileges: ALL_PRIVS[..n].to_vec() } }
        pub fn all() -> Self { Self::wildcard(6) }
        pub fn read_only() -> Self { Self::wildcard(1) }
        pub fn matches_db(&self, db: &str) -> bool { rbac_pattern_matches(&self.database, db) }
        pub fn matches_table(&self, db: &str, tbl: &str) -> bool { self.matches_db(db) && rbac_pattern_matches(&self.table, tbl) }
        pub fn allows(&self, p: Privilege) -> bool { self.privileges.contains(&Privilege::Admin) || self.privileges.contains(&p) }
    }
}
def_fns! {
    fn default_wc() -> String { "*".into() }
    pub fn is_rbac_wildcard(p: &str) -> bool { let p = p.trim(); !p.is_empty() && p.bytes().all(|b| b == b'*') }
    pub fn is_builtin_rbac_role(name: &str) -> bool { expand_builtin_rbac_role(name).is_some() }
    #[inline] fn bd_int_digits(d: &BigDecimal) -> i128 { d.digits() as i128 - i128::from(d.fractional_digit_count()) }
    pub fn days_since_epoch(nd: NaiveDate) -> i32 { (nd - NaiveDate::from_ymd_opt(1970, 1, 1).unwrap()).num_days() as i32 }
    #[inline] pub fn cmp_str_ci(a: &str, b: &str) -> Ordering { if a.is_ascii() && b.is_ascii() { a.bytes().map(|x| x.to_ascii_lowercase()).cmp(b.bytes().map(|x| x.to_ascii_lowercase())) } else { a.chars().flat_map(char::to_lowercase).cmp(b.chars().flat_map(char::to_lowercase)) } }
    pub fn expand_builtin_rbac_role(name: &str) -> Option<Vec<RbacGrant>> { Some(vec![RbacGrant::wildcard(match name.trim().to_ascii_lowercase().as_str() { "reader" | "read_only" | "readonly" | "viewer" => 1, "writer" | "dml" => 4, "ddl" | "ddl_admin" | "read_write" | "readwrite" => 5, "admin" | "owner" | "simpledb_admin" => 6, _ => return None })]) }
    #[inline] pub(crate) fn decode_f64_dyadic(f: f64) -> (bool, u64, i32) { let b = f.to_bits(); let (s, eb, fr) = ((b >> 63) != 0, ((b >> 52) & 0x7ff) as i32, b & ((1u64 << 52) - 1)); let (m, e) = if eb > 0 { ((1u64 << 52) | fr, eb - 1075) } else { (fr, -1074) }; let tz = m.trailing_zeros(); (s, m >> tz, e + tz as i32) }
    #[inline] #[allow(clippy::possible_missing_else)] fn u256_shl(v: u128, sh: u32) -> [u64; 4] { let (mut o, w, b, lo, hi) = ([0u64; 4], (sh / 64) as usize, sh % 64, v as u64, (v >> 64) as u64); if w < 4 { o[w] |= lo << b; } if w + 1 < 4 { o[w + 1] |= if b == 0 { hi } else { (lo >> (64 - b)) | (hi << b) }; } if b != 0 && w + 2 < 4 { o[w + 2] |= hi >> (64 - b); } o }
    fn cmp_pos_f64_dec(f: f64, d: Decimal) -> Ordering { if f >= DEC_MAX_F64 { return Ordering::Greater; } else if f < 1e-29 { return Ordering::Less; } let ((_, mf, e), (md, s)) = (decode_f64_dyadic(f), (d.mantissa().unsigned_abs(), d.scale())); let (lb, sh) = ((mf as u128) * 5u128.pow(s), e + s as i32); let (l, r) = if sh >= 0 { (u256_shl(lb, sh as u32), u256_shl(md, 0)) } else { (u256_shl(lb, 0), u256_shl(md, (-sh) as u32)) }; l.iter().rev().cmp(r.iter().rev()) }
    fn cmp_f64_dec(f: f64, d: Decimal) -> Ordering { if d.is_zero() { return (f > 0.0).cmp(&(f < 0.0)); } match (f < 0.0, d.is_sign_negative()) { (true, false) => Ordering::Less, (false, true) => Ordering::Greater, (true, true) => cmp_pos_f64_dec(-f, -d).reverse(), (false, false) => cmp_pos_f64_dec(f, d) } }
}
// PERF-7: zero-allocation ASCII case-insensitive wildcard glob matcher.
pub fn rbac_pattern_matches(pattern: &str, value: &str) -> bool {
    let (p, v) = (pattern.trim().as_bytes(), value.as_bytes()); if p.is_empty() { return false; }
    let (mut pi, mut vi, mut star, mut mv) = (0usize, 0usize, None, 0usize); while vi < v.len() {
        if pi < p.len() && p[pi] == b'*' { (star, pi, mv) = (Some(pi), pi + 1, vi); } else if pi < p.len() && p[pi].eq_ignore_ascii_case(&v[vi]) { (pi, vi) = (pi + 1, vi + 1); } else if let Some(sp) = star { (pi, mv, vi) = (sp + 1, mv + 1, mv + 1); } else { return false; }
    }
    p[pi..].iter().all(|&b| b == b'*')
}
impl TenantContext {
    def_fns! {
        pub fn default_tenant() -> Self { Self { tenant_id: DEFAULT_TENANT_ID, tenant_slug: DEFAULT_TENANT_SLUG.into(), role: ApiKeyRole::ReadWrite, quota: TenantQuota::default(), migrating_read_only: false, principal: "default".into(), rbac_roles: Vec::new(), grants: Vec::new(), enforce_rbac: false, privilege_ceiling: None } }
        pub fn is_read_only(&self) -> bool { self.role == ApiKeyRole::ReadOnly || self.migrating_read_only || self.privilege_ceiling.as_ref().is_some_and(|c| c.is_read_only()) }
        pub fn has_custom_grants(&self) -> bool { self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty() || self.privilege_ceiling.as_ref().is_some_and(|c| c.has_custom_grants()) }
        pub fn is_tenant_admin(&self) -> bool {
            !self.is_read_only()
                && (!(self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty())
                    || self.grants.iter().any(|g| is_rbac_wildcard(&g.database) && is_rbac_wildcard(&g.table) && g.allows(Privilege::Admin)))
                && self.privilege_ceiling.as_ref().is_none_or(|c| c.is_tenant_admin())
        }
        pub fn can_see_database(&self, db: &str) -> bool {
            (!(self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty()) || self.grants.iter().any(|g| g.matches_db(db) && !g.privileges.is_empty()))
                && self.privilege_ceiling.as_ref().is_none_or(|c| c.can_see_database(db))
        }
        pub fn can_see_table(&self, db: &str, t: &str) -> bool {
            (!(self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty()) || self.grants.iter().any(|g| g.matches_table(db, t) && !g.privileges.is_empty()))
                && self.privilege_ceiling.as_ref().is_none_or(|c| c.can_see_table(db, t))
        }
    }
    /// Return a copy of `self` intersected with `ceiling` (so nested trigger chains compute
    /// `invoker ∩ definer_1 ∩ ... ∩ definer_k` with exact arbitrary-glob semantics).
    pub fn with_privilege_ceiling(&self, mut ceiling: TenantContext) -> Self {
        let mut out = self.clone();
        if let Some(prev) = out.privilege_ceiling.take() {
            ceiling.privilege_ceiling = Some(prev);
        }
        out.privilege_ceiling = Some(Box::new(ceiling));
        out
    }
    pub fn check_privilege(&self, db: &str, tbl: Option<&str>, p: Privilege) -> DbResult<()> {
        ensure!(p == Privilege::Select || !self.is_read_only() => DbError::ReadOnly);
        if let Some(ref c) = self.privilege_ceiling {
            c.check_privilege(db, tbl, p)?;
        }
        let own_custom = self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty();
        if (db.eq_ignore_ascii_case("information_schema") && p == Privilege::Select) || !own_custom
        { return Ok(()); }
        let ok = self.grants.iter().any(|g| {
            g.allows(p) && tbl.map_or_else(|| g.matches_db(db) && (p == Privilege::Select || is_rbac_wildcard(&g.table)), |t| g.matches_table(db, t))
        }); ok.then_some(()).ok_or_else(|| {
            let obj = tbl.map_or_else(|| db.into(), |t| format!("{db}.{t}")); let pr = &self.principal;
            DbError::Forbidden(format!("principal '{pr}' lacks {p:?} privilege on '{obj}'"))
        })
    }
}
impl Collation {
    def_fns! {
        pub fn from_name(n: &str) -> Self { match n.trim().trim_matches(['`', '\'']).to_ascii_lowercase().as_str() { "utf8mb4_0900_bin" => Self::Utf8mb4Bin, "utf8mb4_bin" => Self::MysqlBin, "gbk_chinese_ci" => Self::GbkChineseCi, s if s.ends_with("general_ci") => Self::MysqlGeneralCi, s if s.contains("unicode_ci") => Self::Utf8mb4UnicodeCi, s if s.contains("_ci") => Self::Utf8mb4GeneralCi, _ => Self::Utf8mb4Bin } }
        #[inline] pub fn is_case_insensitive(self) -> bool { !matches!(self, Self::Utf8mb4Bin | Self::MysqlBin) }
        #[inline] pub fn pad_space(self) -> bool { matches!(self, Self::MysqlBin | Self::MysqlGeneralCi | Self::GbkChineseCi) }
        #[inline] pub fn normalizes_keys(self) -> bool { self.is_case_insensitive() || self.pad_space() }
        // BUG-56b: preserve NO PAD semantics on SHOW CREATE TABLE round-trip.
        pub fn sql_name(self) -> &'static str { ["utf8mb4_0900_bin", "utf8mb4_0900_ai_ci", "utf8mb4_unicode_ci", "utf8mb4_general_ci", "gbk_chinese_ci", "utf8mb4_bin"][self as usize] }
    }
}
macro_rules! def_data_types {
    ($($v:ident $(($t:ty))? $({ $($f:ident: $ft:ty),* })? $(=> $s:literal)?),* $(,)?) => {
        #[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
        pub enum DataType { $($v $(($t))? $({ $($f: $ft),* })?,)* }
        impl DataType {
            fn unit_sql(&self) -> Option<&'static str> { $(if matches!(self, Self::$v {.. }) { return def_data_types!(@opt $($s)?); })* None }
        }
    }; (@opt $s:literal) => { Some($s) }; (@opt) => { None };
}
def_data_types! {
    Boolean => "BOOLEAN", TinyInt => "TINYINT", SmallInt => "SMALLINT", Int => "INT",
    BigInt => "BIGINT", Float => "FLOAT", Double => "DOUBLE", Decimal { precision: u8, scale: u8 },
    Varchar(Option<u32>), Text => "TEXT", Blob => "BLOB", Date => "DATE", DateTime => "DATETIME",
    Timestamp => "TIMESTAMP", Json => "JSON", TimestampFsp(u8), DateTimeFsp(u8),
    UnsignedTinyInt => "TINYINT UNSIGNED", UnsignedSmallInt => "SMALLINT UNSIGNED",
    UnsignedInt => "INT UNSIGNED", UnsignedBigInt => "BIGINT UNSIGNED", Enum(Vec<String>),
    Time => "TIME", TimeFsp(u8), Year => "YEAR", Bit(u8),
}
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimestampFsp(p) => write!(f, "TIMESTAMP({p})"), Self::DateTimeFsp(p) => write!(f, "DATETIME({p})"),
            Self::TimeFsp(p) => write!(f, "TIME({p})"), Self::Bit(m) => write!(f, "BIT({m})"),
            Self::Decimal { precision, scale } => write!(f, "DECIMAL({precision},{scale})"), Self::Varchar(Some(n)) => write!(f, "VARCHAR({n})"),
            Self::Varchar(None) => f.write_str("VARCHAR"), Self::Enum(ms) => {
                let s: Vec<_> = ms.iter().map(|x| format!("'{}'", x.replace('\\', "\\\\").replace('\'', "''"))).collect();
                write!(f, "ENUM({})", s.join(","))
            }
            o => f.write_str(o.unit_sql().unwrap_or("")),
        }
    }
}
const DEC_MAX_F64: f64 = 79_228_162_514_264_337_593_543_950_336.0;
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum FinNum { Dec(Decimal), Dyadic(u64) }
impl_ord_by!(@ord FinNum, |a, b| match (*a, *b) {
    (Self::Dec(x), Self::Dec(y)) => x.cmp(&y), (Self::Dyadic(x), Self::Dyadic(y)) => f64::from_bits(x).total_cmp(&f64::from_bits(y)),
    (Self::Dyadic(fb), Self::Dec(d)) => cmp_f64_dec(f64::from_bits(fb), d),
    (Self::Dec(d), Self::Dyadic(fb)) => cmp_f64_dec(f64::from_bits(fb), d).reverse(),
});
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CanonicalNum {
    NegInf, NegHuge(Reverse<u64>), NegFin(FinNum), NegTiny(Reverse<u64>), Zero, PosTiny(u64), PosFin(FinNum), PosHuge(u64), PosInf, Nan,
}
impl CanonicalNum {
    def_fns! {
        #[inline] fn signed(neg: bool, f: FinNum) -> Self { if neg { Self::NegFin(f) } else { Self::PosFin(f) } }
        #[inline] pub fn from_i64(i: i64) -> Self { if i == 0 { Self::Zero } else { Self::signed(i < 0, FinNum::Dec(Decimal::from(i))) } }
        #[inline] pub fn from_decimal(d: Decimal) -> Self { let n = d.normalize(); if n.is_zero() { Self::Zero } else { Self::signed(n.is_sign_negative(), FinNum::Dec(n)) } }
    }
    pub fn from_f64(f: f64) -> Self {
        let (af, neg) = (f.abs(), f < 0.0); let b = af.to_bits(); match f.classify() {
            Fp::Nan => Self::Nan, Fp::Zero => Self::Zero, Fp::Infinite if neg => Self::NegInf, Fp::Infinite => Self::PosInf,
            _ if af >= DEC_MAX_F64 && neg => Self::NegHuge(Reverse(b)), _ if af >= DEC_MAX_F64 => Self::PosHuge(b),
            _ if af < 1e-29 && neg => Self::NegTiny(Reverse(b)), _ if af < 1e-29 => Self::PosTiny(b), _ => {
                const MAX_M: u128 = (1u128 << 96) - 1;
                let (sign, m, e) = decode_f64_dyadic(f); let dec = match e {
                    0..=95 => (m as u128).checked_shl(e as u32).map(|v| (v, 0u32)), -28..0 => (m as u128)
                        .checked_mul(5u128.pow((-e) as u32)).map(|v| (v, (-e) as u32)),
                    _ => None,
                }.filter(|&(v, _)| v <= MAX_M)
                .map(|(v, s)| { Decimal::from_i128_with_scale(if sign { -(v as i128) } else { v as i128 }, s).normalize() });
                Self::signed(sign, dec.map_or_else(|| FinNum::Dyadic(f.to_bits()), FinNum::Dec))
            }
        }
    }
}
const MAX_DECIMAL_STR_LEN: usize = 512;
fn parse_bounded_big_decimal(s: &str) -> Option<BigDecimal> {
    let t = s.trim(); (!t.is_empty() && t.len() <= MAX_DECIMAL_STR_LEN).then(|| t.parse().ok()).flatten()
}
fn bd_round_int<T>(d: &BigDecimal, max_d: i128, conv: impl FnOnce(&BigDecimal) -> Option<T>, zero: T) -> Option<T> {
    match bd_int_digits(d) {
        id if *d == 0 || id <= -1 => Some(zero), id if id > max_d => None, _ => conv(&d.with_scale_round(0, bigdecimal::RoundingMode::HalfUp)),
    }
}
#[derive(Debug, Clone)]
pub enum Datum {
    Null, Bool(bool), Int64(i64), Float64(f64), Decimal(Decimal), String(String), Bytes(Bytes), Date(i32),
    Timestamp(i64), Jsonb(Jsonb), Enum(u16, String), UInt64(u64), WideDecimal(Box<BigDecimal>),
}
impl Datum {
    def_fns! {
        #[inline] pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
        pub fn as_bool(&self) -> Option<bool> { match self { Self::WideDecimal(d) => Some(**d != 0), Self::UInt64(u) => Some(*u != 0), Self::Bool(b) => Some(*b), Self::Int64(i) => Some(*i != 0), Self::Float64(f) => Some(*f != 0.0), Self::Decimal(d) => Some(!d.is_zero()), _ => None } }
        pub fn as_i64(&self) -> Option<i64> { match self { Self::WideDecimal(d) => d.to_i64(), Self::UInt64(u) => i64::try_from(*u).ok(), Self::Int64(i) => Some(*i), Self::Bool(b) => Some(i64::from(*b)), Self::Float64(f) if f.is_finite() => Some(*f as i64), Self::Decimal(d) => d.to_i64(), Self::String(s) => s.trim().parse().ok(), _ => None } }
        pub fn as_f64(&self) -> Option<f64> { match self {
            Self::WideDecimal(d) => d.to_f64(), Self::UInt64(u) => Some(*u as f64),
            Self::Float64(f) => Some(*f), Self::Int64(i) => Some(*i as f64),
            // Divide only when both operands are exact in binary64. Otherwise parse
            // the full decimal once to avoid rounding its integer and fraction separately.
            Self::Decimal(d) if d.scale() == 0 || d.is_zero() => d.to_f64(),
            Self::Decimal(d) if d.scale() <= 22 && d.mantissa().unsigned_abs() <= 1 << 53 =>
                Some(d.mantissa() as f64 / 10_u128.pow(d.scale()) as f64),
            Self::Decimal(d) => d.to_string().parse().ok(),
            Self::Bool(b) => Some(f64::from(*b)), Self::String(s) => s.trim().parse().ok(), _ => None,
        } }
        pub fn as_decimal(&self) -> Option<Decimal> { match self { Self::UInt64(u) => Some(Decimal::from(*u)), Self::Decimal(d) => Some(*d), Self::Int64(i) => Some(Decimal::from(*i)), Self::Float64(f) => Decimal::try_from(*f).ok(), Self::Bool(b) => Some(Decimal::from(i64::from(*b))), Self::WideDecimal(d) => Decimal::from_str_exact(&d.normalized().to_plain_string()).ok(), Self::String(s) => { let t = s.trim(); t.parse().ok().or_else(|| Decimal::from_scientific(t).ok()) } _ => None } }
        fn parse_big_decimal_raw(&self) -> Option<BigDecimal> { match self { Self::WideDecimal(d) => Some(d.as_ref().clone()), Self::Float64(f) => BigDecimal::try_from(*f).ok(), Self::Int64(i) => Some((*i).into()), Self::UInt64(i) => Some((*i).into()), Self::Bool(b) => Some(i64::from(*b).into()), Self::String(s) => parse_bounded_big_decimal(s), Self::Decimal(d) => d.to_string().parse().ok(), _ => None } }
        pub fn as_str(&self) -> Option<&str> { match self { Self::String(s) | Self::Enum(_, s) => Some(s.as_str()), _ => None } }
        pub fn exact_decimal(d: BigDecimal) -> Self { let fr = d.fractional_digit_count(); if d.digits() <= 29 && (0..=28).contains(&fr) && bd_int_digits(&d) <= 29 && let Ok(dec) = Decimal::from_str_exact(&d.to_plain_string()) { Self::Decimal(dec) } else { Self::WideDecimal(Box::new(d)) } }
        // BUG-97: bound string-parsed BigDecimal precision/scale to prevent OOM DoS in SQL ops.
        pub fn as_big_decimal(&self) -> Option<BigDecimal> { let d = self.parse_big_decimal_raw()?; (!(matches!(self, Self::String(_)) && (d.digits() > 128 || d.fractional_digit_count().unsigned_abs() > 128))).then_some(d) }
        // BUG-101: response-side JSON decoder that NEVER interprets request-param `$smdb_*` sentinels.
        pub fn try_from_response_json(val: &serde_json::Value) -> DbResult<Self> { match val { serde_json::Value::Null => Ok(Self::Null), serde_json::Value::Bool(b) => Ok(Self::Bool(*b)), serde_json::Value::Number(n) => Ok(n.as_i64().map(Self::Int64).or_else(|| n.as_u64().map(Self::UInt64)).unwrap_or_else(|| Self::Float64(n.as_f64().unwrap_or(0.0)))), serde_json::Value::String(s) => Ok(Self::String(s.clone())), _ => Jsonb::try_from_serde_value(val).map(Self::Jsonb) } }
        pub fn from_json_param(val: &serde_json::Value) -> Self { Self::try_from_json_param(val).unwrap_or_else(|_| Jsonb::try_from_serde_value(val).map_or(Self::Null, Self::Jsonb)) }
        pub fn to_http_json(&self) -> serde_json::Value { serde_json::to_value(self).unwrap_or(serde_json::Value::Null) }
        // BUG-105: unify SQL BOOL with numeric domain in SQL comparisons/sorting.
        #[inline] pub fn cmp_sql(&self, o: &Self) -> Ordering { match (self.canonical_parts(), o.canonical_parts()) { (CanonicalDatum::Bool(b), CanonicalDatum::Num(_) | CanonicalDatum::Wide(_)) => Self::Int64(i64::from(b)).cmp_total(o), (CanonicalDatum::Num(_) | CanonicalDatum::Wide(_), CanonicalDatum::Bool(b)) => self.cmp_total(&Self::Int64(i64::from(b))), _ => self.cmp_total(o) } }
    }
    pub fn to_string_lossy(&self) -> Option<String> {
        Some(match self {
            Self::Null => return None, Self::Bool(b) => if *b { "1" } else { "0" }.into(),
            Self::Int64(i) => i.to_string(), Self::Float64(f) => f.to_string(),
            Self::WideDecimal(d) => d.to_plain_string(), Self::UInt64(u) => u.to_string(),
            Self::Enum(_, l) => l.clone(), Self::Decimal(d) => d.to_string(),
            Self::String(s) => s.clone(), Self::Bytes(b) => String::from_utf8_lossy(b).into_owned(),
            Self::Jsonb(j) => j.as_ref().to_json_string(), Self::Date(d) => NaiveDate::from_ymd_opt(1970, 1, 1)?
                .checked_add_signed(chrono::Duration::days(*d as i64))?.format("%Y-%m-%d").to_string(),
            Self::Timestamp(us) => DateTime::<Utc>::from_timestamp_micros(*us)?.format("%Y-%m-%d %H:%M:%S%.6f").to_string(),
        })
    }
    pub fn cast_to(&self, ty: &DataType) -> DbResult<Datum> {
        if self.is_null() { return Ok(Datum::Null); }
        let unwrap_json = !matches!(ty, DataType::Json | DataType::Blob | DataType::Varchar(_) | DataType::Text);
        let inner = match self { Self::Jsonb(j) if unwrap_json => Some(j.as_ref().to_datum()), _ => None }; let src = inner.as_ref().unwrap_or(self);
        let te = || DbError::TypeError(format!("cannot cast {self:?} to {ty}")); let oor = DbError::DataOutOfRange;
        let oor_src = || oor(format!("{src:?} out of {ty} range")); match ty {
            DataType::Enum(ms) => {
                let idx = match src {
                    Self::Int64(n) => usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)),
                    Self::UInt64(n) => usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)),
                    v => v.as_str().and_then(|s| ms.iter().position(|m| m == s)),
                }; let i = idx.filter(|&i| i < ms.len()).ok_or_else(te)?;
                let rk = u16::try_from(i + 1).map_err(|_| oor("ENUM rank overflow".into()))?; Ok(Self::Enum(rk, ms[i].clone()))
            }
            DataType::UnsignedTinyInt
            | DataType::UnsignedSmallInt
            | DataType::UnsignedInt
            | DataType::UnsignedBigInt => {
                let max = match ty {
                    DataType::UnsignedTinyInt => u8::MAX as u64, DataType::UnsignedSmallInt => u16::MAX as u64,
                    DataType::UnsignedInt => u32::MAX as u64, _ => u64::MAX,
                }; let d = src.parse_big_decimal_raw().ok_or_else(te)?; let n = bd_round_int(&d, 21, |x| x.to_u64(), 0).filter(|&n| n <= max)
                    .ok_or_else(oor_src)?;
                Ok(if matches!(ty, DataType::UnsignedBigInt) { Self::UInt64(n) } else { Self::Int64(n as i64) })
            }
            DataType::Decimal { precision: p, scale: s } => {
                ensure!(*s <= *p => DbError::SemanticError(format!("scale {s} > precision {p}"))); let max_i = i128::from(*p - *s);
                let dec_oor = || oor(format!("decimal outside {ty} range")); let d = src.parse_big_decimal_raw().ok_or_else(te)?;
                let r = match bd_int_digits(&d) {
                    id if d == 0 || id < -i128::from(*s) => { BigDecimal::new(0.into(), i64::from(*s)) }
                    id if id > max_i => return Err(dec_oor()), _ => d.with_scale_round(i64::from(*s), bigdecimal::RoundingMode::HalfUp),
                }; let ok = r == 0 || (bd_int_digits(&r) <= max_i && r.digits() <= u64::from(*p)); ensure!(ok => dec_oor()); match *p {
                    30.. => Ok(Self::WideDecimal(Box::new(r))),..=28 => Decimal::from_str_exact(&r.to_plain_string()).map(Self::Decimal).map_err(|_| dec_oor()),
                    _ => Ok(Self::exact_decimal(r)),
                }
            }
            DataType::Boolean => match src {
                Self::String(s) => match s.trim().to_ascii_lowercase().as_str() {
                    "true" | "1" | "yes" => Ok(Self::Bool(true)), "false" | "0" | "no" => Ok(Self::Bool(false)), _ => Err(te()),
                }, o => o.as_bool().map(Self::Bool).ok_or_else(te),
            }, DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
                let v = match src {
                    Self::Int64(i) => *i, Self::Bool(b) => i64::from(*b), Self::Float64(f) => {
                        let r = f.round(); let ok = f.is_finite() && r >= (i64::MIN as f64) && r < 9_223_372_036_854_775_808.0;
                        ensure!(ok => oor_src()); r as i64
                    }
                    _ => { let d = src.parse_big_decimal_raw().ok_or_else(te)?; bd_round_int(&d, 20, |x| x.to_i64(), 0).ok_or_else(oor_src)? }
                }; let (lo, hi) = match ty {
                    DataType::TinyInt => (i8::MIN as i64, i8::MAX as i64), DataType::SmallInt => (i16::MIN as i64, i16::MAX as i64),
                    DataType::Int => (i32::MIN as i64, i32::MAX as i64), _ => (i64::MIN, i64::MAX),
                }; (lo..=hi).contains(&v).then_some(Self::Int64(v)).ok_or_else(|| oor(format!("{v} out of {ty} range")))
            }
            DataType::Float | DataType::Double => src.as_f64().map(Self::Float64).ok_or_else(te), DataType::Varchar(_) | DataType::Text => {
                let s = match self { Self::Jsonb(j) => j.as_ref().unquote(), o => o.to_string_lossy().unwrap_or_default() };
                if let DataType::Varchar(Some(lim)) = ty {
                    let ok = s.chars().count() <= *lim as usize; ensure!(ok => oor(format!("string exceeds VARCHAR({lim})")));
                }
                Ok(Self::String(s))
            }
            DataType::Blob => Ok(Self::Bytes(match self {
                Self::Bytes(b) => b.clone(), Self::String(s) => Bytes::from(s.as_bytes().to_vec()),
                Self::Jsonb(j) => j.as_bytes().clone(), _ => Bytes::from(self.to_string_lossy().unwrap_or_default().into_bytes()),
            })), DataType::Date => match src {
                Self::Date(d) => Ok(Self::Date(*d)), Self::Timestamp(us) => DateTime::<Utc>::from_timestamp_micros(*us)
                    .map(|dt| Self::Date(days_since_epoch(dt.date_naive()))).ok_or_else(|| oor("invalid timestamp".into())),
                Self::String(s) => NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map(|nd| Self::Date(days_since_epoch(nd)))
                    .map_err(|_| DbError::TypeError(format!("invalid DATE '{s}'"))),
                _ => Err(te()),
            }, DataType::TimestampFsp(p) | DataType::DateTimeFsp(p) => {
                ensure!(*p <= 6 => DbError::SemanticError(format!("fsp {p} exceeds max 6")));
                let Self::Timestamp(us) = src.cast_to(&DataType::Timestamp)? else { return Err(te()); }; let u = 10_i64.pow(6 - u32::from(*p));
                // BUG-55: checked_mul prevents overflow on i64::MIN timestamps.
                us.div_euclid(u).checked_mul(u).map(Self::Timestamp).ok_or_else(|| oor("TIMESTAMP out of range".into()))
            }
            DataType::DateTime | DataType::Timestamp => {
                let chk = |val: i64, mult: i64, lbl: &str| {
                    val.checked_mul(mult).filter(|&u| DateTime::<Utc>::from_timestamp_micros(u).is_some())
                        .map(Self::Timestamp).ok_or_else(|| oor(format!("{lbl} {val} out of TIMESTAMP range")))
                }; match src {
                    Self::Timestamp(us) => Ok(Self::Timestamp(*us)), Self::Int64(s) => chk(*s, 1_000_000, "TIMESTAMP"),
                    Self::Date(d) => chk(*d as i64, 86_400_000_000, "DATE"), Self::String(s) => parse_timestamp_str(s).map(Self::Timestamp),
                    _ => Err(te()),
                }
            }
            DataType::Json => match self {
                Self::Jsonb(j) => Ok(Self::Jsonb(j.clone())), Self::String(s) => Jsonb::from_json_str(s).map(Self::Jsonb),
                Self::Float64(f) if !f.is_finite() => { Err(DbError::InvalidJson("NaN/Inf not valid JSON".into())) }
                Self::Decimal(_) | Self::WideDecimal(_) => { Jsonb::from_json_str(&self.to_string_lossy().unwrap()).map(Self::Jsonb) }
                Self::Date(_) | Self::Timestamp(_) => self.to_string_lossy()
                    .map(|s| Self::Jsonb(Jsonb::from_serde_value(&serde_json::Value::String(s)))).ok_or_else(|| oor("invalid temporal value".into())),
                Self::Bytes(_) => Err(DbError::InvalidJson(format!("cannot cast {self:?} to JSON"))),
                _ => Ok(Self::Jsonb(Jsonb::from_serde_value(&self.to_http_json()))),
            },
            DataType::Year => {
                let raw = match src {
                    Self::String(s) => {
                        let t = s.trim();
                        if t.len() <= 2 && let Ok(v) = t.parse::<i64>() {
                            if (0..=69).contains(&v) { 2000 + v } else if (70..=99).contains(&v) { 1900 + v } else { return Err(oor(format!("YEAR out of range: {s}"))); }
                        } else {
                            t.parse::<i64>().map_err(|_| te())?
                        }
                    }
                    _ => src.as_i64().ok_or_else(te)?,
                };
                let y = if raw == 0 || (1901..=2155).contains(&raw) { raw }
                    else if (1..=69).contains(&raw) { 2000 + raw }
                    else if (70..=99).contains(&raw) { 1900 + raw }
                    else { return Err(oor(format!("YEAR value {raw} out of range"))); };
                Ok(Self::Int64(y))
            }
            DataType::Bit(m) => {
                let bits = (*m).clamp(1, 64);
                let u: u64 = match src {
                    Self::UInt64(u) => *u,
                    Self::Bool(b) => u64::from(*b),
                    Self::Int64(i) if *i >= 0 => *i as u64,
                    Self::Bytes(b) => {
                        ensure!(b.len() <= 8 => oor("BIT value exceeds 64 bits".into()));
                        b.iter().fold(0u64, |acc, &x| (acc << 8) | u64::from(x))
                    }
                    Self::String(s) => {
                        let t = s.trim();
                        if let Ok(v) = t.parse::<u64>() { v }
                        else {
                            let bs = t.as_bytes();
                            ensure!(bs.len() <= 8 => oor("BIT value exceeds 64 bits".into()));
                            bs.iter().fold(0u64, |acc, &x| (acc << 8) | u64::from(x))
                        }
                    }
                    _ => return Err(te()),
                };
                let max_val = if bits == 64 { u64::MAX } else { (1u64 << bits) - 1 };
                ensure!(u <= max_val => oor(format!("BIT({bits}) value {u} out of range")));
                Ok(Self::UInt64(u))
            }
            DataType::Time | DataType::TimeFsp(_) => {
                let fsp = match ty { DataType::TimeFsp(p) => { ensure!(*p <= 6 => DbError::SemanticError(format!("fsp {p} exceeds max 6"))); Some(*p) } _ => None };
                let us: i64 = match src {
                    Self::Timestamp(u) => {
                        let dt = DateTime::<Utc>::from_timestamp_micros(*u).ok_or_else(|| oor("invalid timestamp".into()))?;
                        (chrono::Timelike::num_seconds_from_midnight(&dt.time()) as i64) * 1_000_000 + (chrono::Timelike::nanosecond(&dt.time()) / 1000) as i64
                    }
                    Self::String(s) => parse_time_str_us(s)?,
                    Self::Int64(n) => {
                        let neg = *n < 0;
                        let a = n.unsigned_abs();
                        let (h, m, s) = (a / 10000, (a / 100) % 100, a % 100);
                        ensure!(h <= 838 && m < 60 && s < 60 => oor(format!("TIME {n} out of range")));
                        let tot = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000;
                        if neg { -tot } else { tot }
                    }
                    _ => return Err(te()),
                };
                Ok(Self::String(format_time_us(us, fsp)))
            }
        }
    }
    // BUG-55 + BUG-81: fallible param decoder enforcing MAX_JSONB_DEPTH & lossless $smdb_json wrapper.
    pub fn try_from_json_param(val: &serde_json::Value) -> DbResult<Self> {
        if let serde_json::Value::Object(m) = val && m.len() == 1 && let Some((k, v)) = m.iter().next()
        {
            if k == "$smdb_json" { return Jsonb::try_from_serde_value(v).map(Self::Jsonb); }
            if let serde_json::Value::String(s) = v {
                if k == "$smdb_f64" {
                    return match s.as_str() {
                        "NaN" => Ok(Self::Float64(f64::NAN)), "Infinity" => Ok(Self::Float64(f64::INFINITY)),
                        "-Infinity" => Ok(Self::Float64(f64::NEG_INFINITY)), _ => Err(DbError::TypeError(format!("invalid $smdb_f64 '{s}'"))),
                    };
                }
                let t = s.trim(); let p = match k.as_str() {
                    "$smdb_hex" => hex::decode(s).ok().map(|b| Self::Bytes(b.into())), "$smdb_i64" => t.parse().ok().map(Self::Int64),
                    "$smdb_decimal" => parse_bounded_big_decimal(t)
                        .filter(|d| { d.fractional_digit_count().unsigned_abs() <= 65 && d.digits() <= 65 }).map(Self::exact_decimal),
                    "$smdb_date" => NaiveDate::parse_from_str(t, "%Y-%m-%d").ok().map(|d| Self::Date(days_since_epoch(d))),
                    "$smdb_timestamp" => parse_timestamp_str(s).ok().map(Self::Timestamp), _ => None,
                }; if let Some(d) = p { return Ok(d); }
            }
        }
        Self::try_from_response_json(val)
    }
    #[inline]
    fn canonical_parts(&self) -> CanonicalDatum<'_> {
        match self {
            Self::WideDecimal(d) => CanonicalDatum::Wide(d), Self::Enum(_, s) | Self::String(s) => CanonicalDatum::Str(s),
            Self::UInt64(u) => CanonicalDatum::Num(CanonicalNum::from_decimal(Decimal::from(*u))), Self::Null => CanonicalDatum::Null,
            Self::Bool(b) => CanonicalDatum::Bool(*b), Self::Int64(i) => CanonicalDatum::Num(CanonicalNum::from_i64(*i)),
            Self::Float64(f) => CanonicalDatum::Num(CanonicalNum::from_f64(*f)),
            Self::Decimal(d) => CanonicalDatum::Num(CanonicalNum::from_decimal(*d)), Self::Bytes(b) => CanonicalDatum::Bytes(b),
            Self::Date(d) => CanonicalDatum::Date(*d), Self::Timestamp(t) => CanonicalDatum::Timestamp(*t), Self::Jsonb(j) => {
                let r = j.as_ref(); match r.tag() {
                    0 => CanonicalDatum::JsonNull, 1 | 2 => CanonicalDatum::Bool(r.tag() == 2),
                    3..=5 => CanonicalDatum::Num(r.as_canonical_num().unwrap_or(CanonicalNum::Nan)),
                    6 => CanonicalDatum::Str(r.as_str().unwrap_or("")), _ => CanonicalDatum::JsonRaw(SemanticJsonbRef(r)),
                }
            }
        }
    }
    #[inline]
    pub fn cmp_total(&self, o: &Self) -> Ordering {
        match (self, o) {
            (Self::WideDecimal(a), Self::WideDecimal(b)) => a.cmp(b),
            (Self::WideDecimal(a), b) if matches!(b.canonical_parts(), CanonicalDatum::Num(_)) => {
                if let Some(rhs) = b.as_big_decimal() { (**a).cmp(&rhs) } else if let Self::Jsonb(j) = b { self.cmp_total(&j.as_ref().to_datum()) } else if b.as_f64() == Some(f64::NEG_INFINITY) { Ordering::Greater } else { Ordering::Less }
            }
            (a, Self::WideDecimal(_)) if matches!(a.canonical_parts(), CanonicalDatum::Num(_)) => { o.cmp_total(self).reverse() }
            (Self::Int64(a), Self::Int64(b)) => a.cmp(b), (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Float64(a), Self::Float64(b)) if !a.is_nan() && !b.is_nan() => {
                if *a == 0.0 && *b == 0.0 { Ordering::Equal } else { a.partial_cmp(b).unwrap() }
            }
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b), _ => self.canonical_parts().cmp(&o.canonical_parts()),
        }
    }
}
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalDatum<'a> {
    Null, JsonNull, Bool(bool), Num(CanonicalNum), Wide(&'a BigDecimal), Str(&'a str), Bytes(&'a [u8]), Date(i32),
    Timestamp(i64), JsonRaw(SemanticJsonbRef<'a>),
}
impl_ord_by!(Datum, |a, b| a.cmp_total(b));
impl Hash for Datum {
    #[inline]
    fn hash<H: Hasher>(&self, s: &mut H) {
        if let Self::WideDecimal(d) = self {
            let norm = d.normalized(); if norm.digits() <= 29
                && norm.fractional_digit_count().unsigned_abs() <= 28 && let Ok(n) = Decimal::from_str_exact(&norm.to_plain_string())
            { return Self::Decimal(n).hash(s); }
            if let Some(f) = norm.to_f64() && f.is_finite() && BigDecimal::try_from(f).ok().as_ref() == Some(&norm)
            { return Self::Float64(f).hash(s); }
            return CanonicalDatum::Wide(&norm).hash(s);
        }
        self.canonical_parts().hash(s);
    }
}
macro_rules! def_datum_wire {
    (<$s:ident, $b:ident> @copy $($c:ident),*; @all $($v:ident $(($($ft:ty),*))?),* $(,)?) => {
        #[derive(Serialize, Deserialize)]
        enum DatumBin<$s, $b> { $($v $(($($ft),*))?),* }
        impl Datum {
            fn to_wire(&self) -> DatumBin<&str, &[u8]> {
                match self {
                    Self::Null => DatumBin::Null, $(Self::$c(v) => DatumBin::$c(*v),)*
                    Self::Decimal(d) => DatumBin::Decimal(d.serialize()), Self::String(v) => DatumBin::String(v.as_str()),
                    Self::Bytes(b) => DatumBin::Bytes(b.as_ref()), Self::Jsonb(j) => DatumBin::Jsonb(j.as_bytes().as_ref()),
                    Self::Enum(i, v) => DatumBin::Enum(*i, v.as_str()), Self::WideDecimal(d) => DatumBin::WideDecimal(d.to_plain_string()),
                }
            }
            fn from_wire<E: serde::de::Error>(w: DatumBin<String, Vec<u8>>) -> Result<Self, E> {
                match w {
                    DatumBin::Null => Ok(Self::Null), $(DatumBin::$c(v) => Ok(Self::$c(v)),)*
                    DatumBin::Decimal(raw) => {
                        let ok = raw[0] == 0 && raw[1] == 0 && raw[2] <= 28 && (raw[3] & 0x7f) == 0;
                        ensure!(ok => E::custom("invalid Decimal wire bytes")); Ok(Self::Decimal(Decimal::deserialize(raw)))
                    }
                    DatumBin::String(s) => Ok(Self::String(s)), DatumBin::Bytes(b) => Ok(Self::Bytes(Bytes::from(b))),
                    DatumBin::Jsonb(b) => { Jsonb::from_bytes(Bytes::from(b)).map(Self::Jsonb).map_err(E::custom) }
                    DatumBin::Enum(i, v) => Ok(Self::Enum(i, v)), DatumBin::WideDecimal(s) => {
                        ensure!(s.len() <= 256 => E::custom("WideDecimal exceeds length bound")); if let Some((_, e)) = s.split_once(['e', 'E']) {
                            let ok = !e.trim().parse::<i64>().is_ok_and(|v| v.unsigned_abs() > 10_000);
                            ensure!(ok => E::custom("WideDecimal exponent out of range"));
                        }
                        s.parse::<BigDecimal>().map(Box::new).map(Self::WideDecimal).map_err(E::custom)
                    }
                }
            }
        }
    };
}
def_datum_wire! {
    <S, B> @copy Bool, Int64, Float64, Date, Timestamp, UInt64; @all Null, Bool(bool), Int64(i64), Float64(f64), Decimal([u8; 16]), String(S),
         Bytes(B), Date(i32), Timestamp(i64), Jsonb(B), Enum(u16, S), UInt64(u64), WideDecimal(String),
}
impl Serialize for Datum {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if !s.is_human_readable() { return self.to_wire().serialize(s); }
        match self {
            Self::Null => s.serialize_none(), Self::Bool(b) => s.serialize_bool(*b),
            Self::Int64(i) => s.serialize_i64(*i), Self::UInt64(u) => s.serialize_u64(*u),
            Self::Float64(f) => s.serialize_f64(*f), Self::Enum(_, v) | Self::String(v) => s.serialize_str(v),
            Self::Bytes(b) => s.serialize_str(&hex::encode(b)), Self::Jsonb(j) => j.serialize(s),
            Self::WideDecimal(_) | Self::Decimal(_) | Self::Date(_) | Self::Timestamp(_) => {
                s.serialize_str(&self.to_string_lossy().unwrap_or_default())
            }
        }
    }
}
impl<'de> Deserialize<'de> for Datum {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        if !d.is_human_readable() { return Self::from_wire(DatumBin::<String, Vec<u8>>::deserialize(d)?); }
        Self::try_from_json_param(&serde_json::Value::deserialize(d)?).map_err(serde::de::Error::custom)
    }
}
pub fn parse_timestamp_str(s: &str) -> DbResult<i64> {
    let t = s.trim(); if let Ok(dt) = DateTime::parse_from_rfc3339(t) { return Ok(dt.timestamp_micros()); }
    const FMTS: [&str; 4] = ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S"];
    for fmt in FMTS { if let Ok(ndt) = NaiveDateTime::parse_from_str(t, fmt) { return Ok(ndt.and_utc().timestamp_micros()); } }
    NaiveDate::parse_from_str(t, "%Y-%m-%d").map(|nd| { nd.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros() })
        .map_err(|_| DbError::TypeError(format!("invalid TIMESTAMP '{s}'")))
}
pub fn parse_time_str_us(s: &str) -> DbResult<i64> {
    let t = s.trim();
    let (neg, rest) = t.strip_prefix('-').map_or((false, t), |r| (true, r));
    let parts: Vec<&str> = rest.split(':').collect();
    ensure!(parts.len() == 2 || parts.len() == 3 => DbError::TypeError(format!("invalid TIME '{s}'")));
    let h: i64 = parts[0].parse().map_err(|_| DbError::TypeError(format!("invalid TIME '{s}'")))?;
    let m: i64 = parts[1].parse().map_err(|_| DbError::TypeError(format!("invalid TIME '{s}'")))?;
    let (sec, frac_us) = if parts.len() == 3 {
        if let Some((sp, fp)) = parts[2].split_once('.') {
            ensure!(!fp.is_empty() && fp.bytes().all(|b| b.is_ascii_digit()) => DbError::TypeError(format!("invalid TIME '{s}'")));
            let sv: i64 = sp.parse().map_err(|_| DbError::TypeError(format!("invalid TIME '{s}'")))?;
            let mut f: String = fp.chars().take(6).collect();
            while f.len() < 6 { f.push('0'); }
            let fv: i64 = f.parse().map_err(|_| DbError::TypeError(format!("invalid TIME '{s}'")))?;
            (sv, fv)
        } else { (parts[2].parse::<i64>().map_err(|_| DbError::TypeError(format!("invalid TIME '{s}'")))?, 0) }
    } else { (0, 0) };
    ensure!((0..=838).contains(&h) && (0..60).contains(&m) && (0..60).contains(&sec) => DbError::DataOutOfRange(format!("TIME '{s}' out of range")));
    let total = (h * 3600 + m * 60 + sec) * 1_000_000 + frac_us;
    Ok(if neg { -total } else { total })
}
pub fn format_time_us(us: i64, fsp: Option<u8>) -> String {
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let total_secs = abs / 1_000_000;
    let frac = (abs % 1_000_000) as u32;
    let (h, m, s) = (total_secs / 3600, (total_secs % 3600) / 60, total_secs % 60);
    let sign = if neg { "-" } else { "" };
    match fsp {
        Some(0) => format!("{sign}{h:02}:{m:02}:{s:02}"),
        Some(p) if p <= 6 => { let val = frac / 10u32.pow(6 - u32::from(p)); let w = p as usize; format!("{sign}{h:02}:{m:02}:{s:02}.{val:0w$}") }
        _ if frac == 0 => format!("{sign}{h:02}:{m:02}:{s:02}"),
        _ => format!("{sign}{h:02}:{m:02}:{s:02}.{frac:06}"),
    }
}
/// Compares `Date`/`Timestamp` values against each other or valid ISO date/timestamp strings.
/// Returns `None` if the operands are not a cross-type temporal comparison or the string is not a valid temporal literal.
#[inline]
pub fn cmp_temporal_pair(a: &Datum, b: &Datum) -> Option<Ordering> {
    const DAY_US: i64 = 86_400_000_000;
    fn cmp_date_str(d: i32, s: &str) -> Option<Ordering> {
        let t = s.trim();
        if let Ok(nd) = NaiveDate::parse_from_str(t, "%Y-%m-%d") {
            return Some(d.cmp(&days_since_epoch(nd)));
        }
        parse_timestamp_str(t).ok().map(|us| (d as i64).saturating_mul(DAY_US).cmp(&us))
    }
    match (a, b) {
        (Datum::Date(d), Datum::Timestamp(us)) => Some((*d as i64).saturating_mul(DAY_US).cmp(us)),
        (Datum::Timestamp(us), Datum::Date(d)) => Some(us.cmp(&(*d as i64).saturating_mul(DAY_US))),
        (Datum::Date(d), Datum::String(s)) => cmp_date_str(*d, s),
        (Datum::String(s), Datum::Date(d)) => cmp_date_str(*d, s).map(Ordering::reverse),
        (Datum::Timestamp(us), Datum::String(s)) => parse_timestamp_str(s).ok().map(|rhs| us.cmp(&rhs)),
        (Datum::String(s), Datum::Timestamp(us)) => parse_timestamp_str(s).ok().map(|lhs| lhs.cmp(us)),
        _ => None,
    }
}
