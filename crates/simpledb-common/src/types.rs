use crate::error::{DbError, DbResult};
use crate::jsonb::{Jsonb, SemanticJsonbRef};
use bigdecimal::BigDecimal;
use bytes::Bytes;
use chrono::{DateTime, Datelike, NaiveDate, NaiveTime, Timelike, Utc};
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
    @extra Hash, Default pub enum Collation {
        #[default] Utf8mb4Bin,
        Utf8mb4GeneralCi,
        Utf8mb4UnicodeCi,
        MysqlGeneralCi,
        GbkChineseCi,
        MysqlBin,
        Utf8mb40900AsCi,
        Utf8mb40900AsCs,
        Utf8mb4Unicode520Ci,
        Latin1SwedishCi,
        Latin1GeneralCi,
        Latin1GeneralCs,
        Latin1Bin,
        AsciiGeneralCi,
        AsciiBin,
        Binary,
        GbkBin,
        Utf8mb3GeneralCi,
        Utf8mb3Bin,
        Utf8mb3UnicodeCi,
        Utf8mb3Unicode520Ci,
    }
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
}
#[inline]
fn is_zero_u16(v: &u16) -> bool { *v == 0 }

/// Standard MySQL `ColumnDefinition41` flags bitmask constants.
pub struct ColumnFlags;
impl ColumnFlags {
    pub const NOT_NULL: u16 = 0x0001;
    pub const PRI_KEY: u16 = 0x0002;
    pub const UNIQUE_KEY: u16 = 0x0004;
    pub const MULTIPLE_KEY: u16 = 0x0008;
    pub const BLOB: u16 = 0x0010;
    pub const UNSIGNED: u16 = 0x0020;
    pub const ZEROFILL: u16 = 0x0040;
    pub const BINARY: u16 = 0x0080;
    pub const ENUM: u16 = 0x0100;
    pub const AUTO_INCREMENT: u16 = 0x0200;
    pub const TIMESTAMP: u16 = 0x0400;
    pub const SET: u16 = 0x0800;
    pub const NUM: u16 = 0x8000;
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnMeta {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_table: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org_name: Option<String>,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub flags: u16,
    #[serde(default, skip_serializing_if = "is_zero_u16")]
    pub collation_id: u16,
}

impl ColumnMeta {
    pub fn simple(name: impl Into<String>, data_type: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            data_type: data_type.into(),
            table: None,
            org_table: None,
            org_name: None,
            flags: 0,
            collation_id: 0,
        }
    }
    #[inline]
    pub fn has_rich_meta(&self) -> bool {
        self.table.is_some()
            || self.org_table.is_some()
            || self.org_name.is_some()
            || self.flags != 0
            || self.collation_id != 0
    }
}

/// MySQL-compatible execution warning / note entry for `SHOW WARNINGS` and OK `warning_count`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlWarning {
    pub level: String,
    pub code: u16,
    pub message: String,
}

impl SqlWarning {
    pub fn warning(code: u16, message: impl Into<String>) -> Self {
        Self { level: "Warning".into(), code, message: message.into() }
    }
    pub fn note(code: u16, message: impl Into<String>) -> Self {
        Self { level: "Note".into(), code, message: message.into() }
    }
    pub fn error(code: u16, message: impl Into<String>) -> Self {
        Self { level: "Error".into(), code, message: message.into() }
    }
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
    pub fn try_from_name(n: &str) -> DbResult<Self> {
        let stripped = n.trim().trim_matches(['`', '\'']);
        match stripped.to_ascii_lowercase().as_str() {
            "utf8mb4_0900_bin" => Ok(Self::Utf8mb4Bin),
            "utf8mb4_0900_ai_ci" => Ok(Self::Utf8mb4GeneralCi),
            "utf8mb4_0900_as_ci" => Ok(Self::Utf8mb40900AsCi),
            "utf8mb4_0900_as_cs" => Ok(Self::Utf8mb40900AsCs),
            "utf8mb4_unicode_ci" => Ok(Self::Utf8mb4UnicodeCi),
            "utf8mb4_unicode_520_ci" => Ok(Self::Utf8mb4Unicode520Ci),
            "utf8mb4_general_ci" => Ok(Self::MysqlGeneralCi),
            "utf8mb4_bin" => Ok(Self::MysqlBin),
            "utf8_general_ci" | "utf8mb3_general_ci" => Ok(Self::Utf8mb3GeneralCi),
            "utf8_bin" | "utf8mb3_bin" => Ok(Self::Utf8mb3Bin),
            "utf8_unicode_ci" | "utf8mb3_unicode_ci" => Ok(Self::Utf8mb3UnicodeCi),
            "utf8_unicode_520_ci" | "utf8mb3_unicode_520_ci" => Ok(Self::Utf8mb3Unicode520Ci),
            "gbk_chinese_ci" => Ok(Self::GbkChineseCi),
            "gbk_bin" => Ok(Self::GbkBin),
            "latin1_swedish_ci" => Ok(Self::Latin1SwedishCi),
            "latin1_general_ci" => Ok(Self::Latin1GeneralCi),
            "latin1_general_cs" => Ok(Self::Latin1GeneralCs),
            "latin1_bin" => Ok(Self::Latin1Bin),
            "ascii_general_ci" => Ok(Self::AsciiGeneralCi),
            "ascii_bin" => Ok(Self::AsciiBin),
            "binary" => Ok(Self::Binary),
            _ => Err(DbError::UnknownCollation(stripped.to_owned())),
        }
    }
    pub fn from_name(n: &str) -> Self {
        Self::try_from_name(n).unwrap_or(Self::Utf8mb4Bin)
    }
    pub fn default_for_charset(charset: &str) -> DbResult<Self> {
        let stripped = charset.trim().trim_matches(['`', '\'']);
        match stripped.to_ascii_lowercase().as_str() {
            "utf8mb4" => Ok(Self::Utf8mb4GeneralCi),
            "utf8" | "utf8mb3" => Ok(Self::Utf8mb3GeneralCi),
            "latin1" => Ok(Self::Latin1SwedishCi),
            "ascii" => Ok(Self::AsciiGeneralCi),
            "binary" => Ok(Self::Binary),
            "gbk" => Ok(Self::GbkChineseCi),
            _ => Err(DbError::UnknownCollation(format!("unknown character set '{stripped}'"))),
        }
    }
    #[inline]
    pub fn is_case_insensitive(self) -> bool {
        matches!(
            self,
            Self::Utf8mb4GeneralCi
                | Self::Utf8mb4UnicodeCi
                | Self::Utf8mb4Unicode520Ci
                | Self::MysqlGeneralCi
                | Self::Utf8mb3GeneralCi
                | Self::Utf8mb3UnicodeCi
                | Self::Utf8mb3Unicode520Ci
                | Self::GbkChineseCi
                | Self::Utf8mb40900AsCi
                | Self::Latin1SwedishCi
                | Self::Latin1GeneralCi
                | Self::AsciiGeneralCi
        )
    }
    #[inline]
    pub fn is_accent_insensitive(self) -> bool {
        matches!(
            self,
            Self::Utf8mb4GeneralCi
                | Self::Utf8mb4UnicodeCi
                | Self::Utf8mb4Unicode520Ci
                | Self::MysqlGeneralCi
                | Self::Utf8mb3GeneralCi
                | Self::Utf8mb3UnicodeCi
                | Self::Utf8mb3Unicode520Ci
                | Self::Latin1SwedishCi
                | Self::Latin1GeneralCi
                | Self::AsciiGeneralCi
        )
    }
    #[inline]
    pub fn pad_space(self) -> bool {
        matches!(
            self,
            Self::Utf8mb4UnicodeCi
                | Self::Utf8mb4Unicode520Ci
                | Self::MysqlGeneralCi
                | Self::Utf8mb3GeneralCi
                | Self::Utf8mb3Bin
                | Self::Utf8mb3UnicodeCi
                | Self::Utf8mb3Unicode520Ci
                | Self::GbkChineseCi
                | Self::MysqlBin
                | Self::Latin1SwedishCi
                | Self::Latin1GeneralCi
                | Self::Latin1GeneralCs
                | Self::Latin1Bin
                | Self::AsciiGeneralCi
                | Self::AsciiBin
                | Self::GbkBin
        )
    }
    #[inline]
    pub fn is_uca(self) -> bool {
        matches!(
            self,
            Self::Utf8mb4GeneralCi
                | Self::Utf8mb4UnicodeCi
                | Self::Utf8mb4Unicode520Ci
                | Self::Utf8mb3UnicodeCi
                | Self::Utf8mb3Unicode520Ci
                | Self::Utf8mb40900AsCi
                | Self::Utf8mb40900AsCs
        )
    }
    #[inline]
    pub fn normalizes_keys(self) -> bool {
        self.is_case_insensitive() || self.pad_space() || self.is_uca()
    }
    // BUG-56b: preserve NO PAD semantics on SHOW CREATE TABLE round-trip.
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Utf8mb4Bin => "utf8mb4_0900_bin",
            Self::Utf8mb4GeneralCi => "utf8mb4_0900_ai_ci",
            Self::Utf8mb4UnicodeCi => "utf8mb4_unicode_ci",
            Self::MysqlGeneralCi => "utf8mb4_general_ci",
            Self::GbkChineseCi => "gbk_chinese_ci",
            Self::MysqlBin => "utf8mb4_bin",
            Self::Utf8mb40900AsCi => "utf8mb4_0900_as_ci",
            Self::Utf8mb40900AsCs => "utf8mb4_0900_as_cs",
            Self::Utf8mb4Unicode520Ci => "utf8mb4_unicode_520_ci",
            Self::Latin1SwedishCi => "latin1_swedish_ci",
            Self::Latin1GeneralCi => "latin1_general_ci",
            Self::Latin1GeneralCs => "latin1_general_cs",
            Self::Latin1Bin => "latin1_bin",
            Self::AsciiGeneralCi => "ascii_general_ci",
            Self::AsciiBin => "ascii_bin",
            Self::Binary => "binary",
            Self::GbkBin => "gbk_bin",
            Self::Utf8mb3GeneralCi => "utf8mb3_general_ci",
            Self::Utf8mb3Bin => "utf8mb3_bin",
            Self::Utf8mb3UnicodeCi => "utf8mb3_unicode_ci",
            Self::Utf8mb3Unicode520Ci => "utf8mb3_unicode_520_ci",
        }
    }
    /// Standard MySQL 8.0/8.4 collation ID (matching `INFORMATION_SCHEMA.COLLATIONS.ID`).
    pub fn id(self) -> u16 {
        match self {
            Self::Utf8mb4Bin => 309,
            Self::Utf8mb4GeneralCi => 255,
            Self::Utf8mb4UnicodeCi => 224,
            Self::MysqlGeneralCi => 45,
            Self::GbkChineseCi => 28,
            Self::MysqlBin => 46,
            Self::Utf8mb40900AsCi => 305,
            Self::Utf8mb40900AsCs => 278,
            Self::Utf8mb4Unicode520Ci => 246,
            Self::Latin1SwedishCi => 8,
            Self::Latin1GeneralCi => 48,
            Self::Latin1GeneralCs => 49,
            Self::Latin1Bin => 47,
            Self::AsciiGeneralCi => 11,
            Self::AsciiBin => 65,
            Self::Binary => 63,
            Self::GbkBin => 87,
            Self::Utf8mb3GeneralCi => 33,
            Self::Utf8mb3Bin => 83,
            Self::Utf8mb3UnicodeCi => 192,
            Self::Utf8mb3Unicode520Ci => 214,
        }
    }
    pub fn from_id(id: u16) -> Option<Self> {
        match id {
            8 => Some(Self::Latin1SwedishCi),
            11 => Some(Self::AsciiGeneralCi),
            28 => Some(Self::GbkChineseCi),
            33 => Some(Self::Utf8mb3GeneralCi),
            45 => Some(Self::MysqlGeneralCi),
            46 => Some(Self::MysqlBin),
            47 => Some(Self::Latin1Bin),
            48 => Some(Self::Latin1GeneralCi),
            49 => Some(Self::Latin1GeneralCs),
            63 => Some(Self::Binary),
            65 => Some(Self::AsciiBin),
            83 => Some(Self::Utf8mb3Bin),
            87 => Some(Self::GbkBin),
            192 => Some(Self::Utf8mb3UnicodeCi),
            214 => Some(Self::Utf8mb3Unicode520Ci),
            224 => Some(Self::Utf8mb4UnicodeCi),
            246 => Some(Self::Utf8mb4Unicode520Ci),
            255 => Some(Self::Utf8mb4GeneralCi),
            278 => Some(Self::Utf8mb40900AsCs),
            305 => Some(Self::Utf8mb40900AsCi),
            309 => Some(Self::Utf8mb4Bin),
            _ => None,
        }
    }
    /// Standard MySQL character set name for this collation.
    pub fn charset(self) -> &'static str {
        match self {
            Self::Utf8mb4Bin
            | Self::Utf8mb4GeneralCi
            | Self::Utf8mb4UnicodeCi
            | Self::Utf8mb4Unicode520Ci
            | Self::MysqlGeneralCi
            | Self::MysqlBin
            | Self::Utf8mb40900AsCi
            | Self::Utf8mb40900AsCs => "utf8mb4",
            Self::Utf8mb3GeneralCi
            | Self::Utf8mb3Bin
            | Self::Utf8mb3UnicodeCi
            | Self::Utf8mb3Unicode520Ci => "utf8mb3",
            Self::GbkChineseCi | Self::GbkBin => "gbk",
            Self::Latin1SwedishCi
            | Self::Latin1GeneralCi
            | Self::Latin1GeneralCs
            | Self::Latin1Bin => "latin1",
            Self::AsciiGeneralCi | Self::AsciiBin => "ascii",
            Self::Binary => "binary",
        }
    }
    #[inline]
    pub fn cmp_str(self, a: &str, b: &str) -> Ordering {
        crate::collation::cmp_str_common(a, b, self)
    }
    #[inline]
    pub fn normalize_str(self, s: &str) -> Datum {
        crate::collation::normalize_str_datum(s, self)
    }
    #[inline]
    pub fn sort_key(self, s: &str) -> Vec<u8> {
        crate::collation::normalize_str_bytes(s, self)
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
    MediumInt => "MEDIUMINT", UnsignedMediumInt => "MEDIUMINT UNSIGNED",
    Binary(u32), Varbinary(u32),
}
impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TimestampFsp(p) => write!(f, "TIMESTAMP({p})"), Self::DateTimeFsp(p) => write!(f, "DATETIME({p})"),
            Self::TimeFsp(p) => write!(f, "TIME({p})"), Self::Bit(m) => write!(f, "BIT({m})"),
            Self::Binary(n) => write!(f, "BINARY({n})"), Self::Varbinary(n) => write!(f, "VARBINARY({n})"),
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
/// Maximum absolute TIME value in microseconds (`838:59:59.000000`, matching MySQL 8.0/8.4).
pub const MAX_TIME_US: i64 = (838 * 3600 + 59 * 60 + 59) * 1_000_000;

/// Extract the leading MySQL numeric prefix `[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?` after
/// skipping leading ASCII whitespace. Returns `None` if no valid numeric prefix exists
/// (including `"NaN"` and `"Infinity"`, which MySQL treats as `0.0`).
pub fn mysql_str_numeric_prefix(s: &str) -> Option<&str> {
    let bytes = s.as_bytes();
    let mut i = 0;
    while i < bytes.len() && bytes[i].is_ascii_whitespace() {
        i += 1;
    }
    let start = i;
    if i < bytes.len() && (bytes[i] == b'+' || bytes[i] == b'-') {
        i += 1;
    }
    let mut has_digits = false;
    while i < bytes.len() && bytes[i].is_ascii_digit() {
        has_digits = true;
        i += 1;
    }
    if i < bytes.len() && bytes[i] == b'.' {
        i += 1;
        while i < bytes.len() && bytes[i].is_ascii_digit() {
            has_digits = true;
            i += 1;
        }
    }
    if !has_digits {
        return None;
    }
    let mut end = i;
    if i < bytes.len() && (bytes[i] == b'e' || bytes[i] == b'E') {
        let mut j = i + 1;
        if j < bytes.len() && (bytes[j] == b'+' || bytes[j] == b'-') {
            j += 1;
        }
        let exp_start = j;
        while j < bytes.len() && bytes[j].is_ascii_digit() {
            j += 1;
        }
        if j > exp_start {
            end = j;
        }
    }
    Some(&s[start..end])
}

/// MySQL string-to-double numeric prefix coercion (`my_strntod`):
/// leading numeric prefix -> finite `f64` (clamping overflows to `±f64::MAX`, never `±Infinity`),
/// non-numeric -> `0.0`.
#[inline]
pub fn mysql_str_to_f64(s: &str) -> f64 {
    let Some(pfx) = mysql_str_numeric_prefix(s) else {
        return 0.0;
    };
    match pfx.parse::<f64>() {
        Ok(f) if f.is_finite() => if f == 0.0 { 0.0 } else { f },
        Ok(f) if f.is_infinite() => if f.is_sign_negative() { -f64::MAX } else { f64::MAX },
        _ => 0.0,
    }
}

/// Parse a string's leading MySQL numeric prefix as an exact `Datum` (`Decimal`/`WideDecimal`)
/// when representable without excessive precision, falling back to `Datum::Float64`.
fn mysql_str_to_numeric_datum(s: &str) -> Datum {
    let Some(pfx) = mysql_str_numeric_prefix(s) else {
        return Datum::Float64(0.0);
    };
    if pfx.len() <= MAX_DECIMAL_STR_LEN
        && let Ok(bd) = pfx.parse::<BigDecimal>()
        && bd.digits() <= 128
        && bd.fractional_digit_count().unsigned_abs() <= 128
    {
        return Datum::exact_decimal(bd);
    }
    Datum::Float64(mysql_str_to_f64(s))
}

#[derive(Debug, Clone)]
pub enum Datum {
    Null, Bool(bool), Int64(i64), Float64(f64), Decimal(Decimal), String(String), Bytes(Bytes), Date(i32),
    Timestamp(i64), Jsonb(Jsonb), Enum(u16, String), UInt64(u64), WideDecimal(Box<BigDecimal>), Time(i64),
}
impl Datum {
    def_fns! {
        #[inline] pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
        pub fn as_bool(&self) -> Option<bool> {
            match self {
                Self::WideDecimal(d) => Some(**d != 0),
                Self::UInt64(u) => Some(*u != 0),
                Self::Bool(b) => Some(*b),
                Self::Int64(i) => Some(*i != 0),
                Self::Float64(f) => Some(*f != 0.0),
                Self::Decimal(d) => Some(!d.is_zero()),
                Self::String(s) => Some(mysql_str_to_f64(s) != 0.0),
                Self::Time(us) => Some(*us != 0),
                _ => None,
            }
        }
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
        // BUG-105 + MySQL numeric-string coercion: unify SQL BOOL and String-vs-Numeric comparisons.
        #[inline]
        pub fn cmp_sql(&self, o: &Self) -> Ordering {
            let is_num = |d: &Self| matches!(
                d,
                Self::Bool(_) | Self::Int64(_) | Self::UInt64(_) | Self::Float64(_) | Self::Decimal(_) | Self::WideDecimal(_)
            );
            match (self, o) {
                (Self::String(s), Self::Float64(rf)) => Self::Float64(mysql_str_to_f64(s)).cmp_total(&Self::Float64(*rf)),
                (Self::Float64(lf), Self::String(s)) => Self::Float64(*lf).cmp_total(&Self::Float64(mysql_str_to_f64(s))),
                (Self::String(s), r) if is_num(r) => {
                    let lhs = mysql_str_to_numeric_datum(s);
                    match r {
                        Self::Bool(b) => lhs.cmp_total(&Self::Int64(i64::from(*b))),
                        _ => lhs.cmp_total(r),
                    }
                }
                (l, Self::String(s)) if is_num(l) => {
                    let rhs = mysql_str_to_numeric_datum(s);
                    match l {
                        Self::Bool(b) => Self::Int64(i64::from(*b)).cmp_total(&rhs),
                        _ => l.cmp_total(&rhs),
                    }
                }
                _ => match (self.canonical_parts(), o.canonical_parts()) {
                    (CanonicalDatum::Bool(b), CanonicalDatum::Num(_) | CanonicalDatum::Wide(_)) => {
                        Self::Int64(i64::from(b)).cmp_total(o)
                    }
                    (CanonicalDatum::Num(_) | CanonicalDatum::Wide(_), CanonicalDatum::Bool(b)) => {
                        self.cmp_total(&Self::Int64(i64::from(b)))
                    }
                    _ => self.cmp_total(o),
                },
            }
        }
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
            Self::Time(us) => format_time_us(*us, None),
        })
    }
    pub fn cast_to(&self, ty: &DataType) -> DbResult<Datum> {
        self.cast_to_with_options(ty, false)
    }
    pub fn cast_to_with_options(&self, ty: &DataType, truncate_fractional: bool) -> DbResult<Datum> {
        if self.is_null() { return Ok(Datum::Null); }
        let unwrap_json = !matches!(
            ty,
            DataType::Json | DataType::Blob | DataType::Binary(_) | DataType::Varbinary(_) | DataType::Varchar(_) | DataType::Text
        );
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
            | DataType::UnsignedMediumInt
            | DataType::UnsignedInt
            | DataType::UnsignedBigInt => {
                let max = match ty {
                    DataType::UnsignedTinyInt => u8::MAX as u64,
                    DataType::UnsignedSmallInt => u16::MAX as u64,
                    DataType::UnsignedMediumInt => 16_777_215u64,
                    DataType::UnsignedInt => u32::MAX as u64,
                    _ => u64::MAX,
                }; let d = src.parse_big_decimal_raw().ok_or_else(te)?; let n = bd_round_int(&d, 21, |x| x.to_u64(), 0).filter(|&n| n <= max)
                    .ok_or_else(oor_src)?;
                Ok(if matches!(ty, DataType::UnsignedBigInt) { Self::UInt64(n) } else { Self::Int64(n as i64) })
            }
            DataType::Decimal { precision: p, scale: s } => {
                ensure!((1..=65).contains(p) => oor(format!("DECIMAL precision {p} out of range (1..=65)")));
                ensure!(*s <= 30 => oor(format!("DECIMAL scale {s} exceeds max 30")));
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
                Self::String(s) => {
                    let t = s.trim();
                    match t.to_ascii_lowercase().as_str() {
                        "true" | "yes" => Ok(Self::Bool(true)),
                        "false" | "no" => Ok(Self::Bool(false)),
                        _ => {
                            if let Some(pfx) = mysql_str_numeric_prefix(t) && pfx.len() == t.len() {
                                Ok(Self::Bool(mysql_str_to_f64(t) != 0.0))
                            } else {
                                Err(te())
                            }
                        }
                    }
                }
                o => o.as_bool().map(Self::Bool).ok_or_else(te),
            }, DataType::TinyInt | DataType::SmallInt | DataType::MediumInt | DataType::Int | DataType::BigInt => {
                let v = match src {
                    Self::Int64(i) => *i, Self::Bool(b) => i64::from(*b), Self::Float64(f) => {
                        let r = f.round(); let ok = f.is_finite() && r >= (i64::MIN as f64) && r < 9_223_372_036_854_775_808.0;
                        ensure!(ok => oor_src()); r as i64
                    }
                    _ => { let d = src.parse_big_decimal_raw().ok_or_else(te)?; bd_round_int(&d, 20, |x| x.to_i64(), 0).ok_or_else(oor_src)? }
                }; let (lo, hi) = match ty {
                    DataType::TinyInt => (i8::MIN as i64, i8::MAX as i64),
                    DataType::SmallInt => (i16::MIN as i64, i16::MAX as i64),
                    DataType::MediumInt => (-8_388_608i64, 8_388_607i64),
                    DataType::Int => (i32::MIN as i64, i32::MAX as i64),
                    _ => (i64::MIN, i64::MAX),
                }; (lo..=hi).contains(&v).then_some(Self::Int64(v)).ok_or_else(|| oor(format!("{v} out of {ty} range")))
            }
            DataType::Float => {
                let f = src.as_f64().ok_or_else(te)?;
                ensure!(f.is_finite() => oor_src());
                let f32_val = f as f32;
                ensure!(f32_val.is_finite() => oor_src());
                Ok(Self::Float64(f64::from(f32_val)))
            }
            DataType::Double => {
                let f = src.as_f64().ok_or_else(te)?;
                ensure!(f.is_finite() => oor_src());
                Ok(Self::Float64(f))
            }
            DataType::Varchar(_) | DataType::Text => {
                let s = match self { Self::Jsonb(j) => j.as_ref().unquote(), o => o.to_string_lossy().unwrap_or_default() };
                if let DataType::Varchar(Some(lim)) = ty {
                    let ok = s.chars().count() <= *lim as usize; ensure!(ok => DbError::DataTooLong(format!("string exceeds VARCHAR({lim})")));
                }
                Ok(Self::String(s))
            }
            DataType::Binary(n) => {
                ensure!(*n <= 255 => DbError::DataOutOfRange(format!("BINARY({n}) exceeds max length 255")));
                let lim = *n as usize;
                let raw = match self {
                    Self::Bytes(b) => b.as_ref().to_vec(),
                    Self::String(s) => s.as_bytes().to_vec(),
                    Self::Jsonb(j) => j.as_bytes().as_ref().to_vec(),
                    _ => self.to_string_lossy().unwrap_or_default().into_bytes(),
                };
                ensure!(raw.len() <= lim => DbError::DataTooLong(format!("value length {} exceeds BINARY({n})", raw.len())));
                let mut padded = raw;
                padded.resize(lim, 0u8);
                Ok(Self::Bytes(Bytes::from(padded)))
            }
            DataType::Varbinary(n) => {
                let lim = *n as usize;
                let raw = match self {
                    Self::Bytes(b) => b.clone(),
                    Self::String(s) => Bytes::from(s.as_bytes().to_vec()),
                    Self::Jsonb(j) => j.as_bytes().clone(),
                    _ => Bytes::from(self.to_string_lossy().unwrap_or_default().into_bytes()),
                };
                ensure!(raw.len() <= lim => DbError::DataTooLong(format!("value length {} exceeds VARBINARY({n})", raw.len())));
                Ok(Self::Bytes(raw))
            }
            DataType::Blob => Ok(Self::Bytes(match self {
                Self::Bytes(b) => b.clone(), Self::String(s) => Bytes::from(s.as_bytes().to_vec()),
                Self::Jsonb(j) => j.as_bytes().clone(), _ => Bytes::from(self.to_string_lossy().unwrap_or_default().into_bytes()),
            })), DataType::Date => match src {
                Self::Date(d) => {
                    validate_date_days(*d)?;
                    Ok(Self::Date(*d))
                }
                Self::Timestamp(us) => {
                    let dt = DateTime::<Utc>::from_timestamp_micros(*us).ok_or_else(|| oor("invalid timestamp".into()))?;
                    let days = days_since_epoch(dt.date_naive());
                    validate_date_days(days)?;
                    Ok(Self::Date(days))
                }
                Self::String(s) => parse_date_str(s).map(Self::Date),
                _ => Err(te()),
            }, DataType::TimestampFsp(p) | DataType::DateTimeFsp(p) => {
                ensure!(*p <= 6 => DbError::SemanticError(format!("fsp {p} exceeds max 6")));
                if let Self::String(s) = src {
                    return parse_timestamp_str_fsp(s, *p, truncate_fractional).map(Self::Timestamp);
                }
                let Self::Timestamp(us) = src.cast_to(&DataType::Timestamp)? else { return Err(te()); };
                round_timestamp_us_fsp(us, *p, truncate_fractional).map(Self::Timestamp)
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
                Self::Date(_) | Self::Timestamp(_) | Self::Time(_) => self.to_string_lossy()
                    .map(|s| Self::Jsonb(Jsonb::from_serde_value(&serde_json::Value::String(s)))).ok_or_else(|| oor("invalid temporal value".into())),
                Self::Bytes(_) => Err(DbError::InvalidJson(format!("cannot cast {self:?} to JSON"))),
                _ => Ok(Self::Jsonb(Jsonb::from_serde_value(&self.to_http_json()))),
            },
            DataType::Year => {
                let raw = match src {
                    Self::Date(d) => {
                        let nd = NaiveDate::from_ymd_opt(1970, 1, 1)
                            .and_then(|e| e.checked_add_signed(chrono::Duration::days(i64::from(*d))))
                            .ok_or_else(|| oor("invalid DATE for YEAR".into()))?;
                        i64::from(nd.year())
                    }
                    Self::Timestamp(us) => {
                        let dt = DateTime::<Utc>::from_timestamp_micros(*us)
                            .ok_or_else(|| oor("invalid TIMESTAMP for YEAR".into()))?;
                        i64::from(dt.year())
                    }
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
                ensure!((1..=64).contains(m) => oor(format!("BIT width {m} out of range (1..=64)")));
                let bits = *m;
                let u: u64 = match src {
                    Self::UInt64(u) => *u,
                    Self::Bool(b) => u64::from(*b),
                    Self::Int64(i) if *i >= 0 => *i as u64,
                    Self::Bytes(b) => {
                        ensure!(b.len() <= 8 => oor("BIT value exceeds 64 bits".into()));
                        b.iter().fold(0u64, |acc, &x| (acc << 8) | u64::from(x))
                    }
                    Self::String(s) => {
                        let bs = s.as_bytes();
                        ensure!(bs.len() <= 8 => oor("BIT value exceeds 64 bits".into()));
                        bs.iter().fold(0u64, |acc, &x| (acc << 8) | u64::from(x))
                    }
                    _ => return Err(te()),
                };
                let max_val = if bits == 64 { u64::MAX } else { (1u64 << bits) - 1 };
                ensure!(u <= max_val => oor(format!("BIT({bits}) value {u} out of range")));
                Ok(Self::UInt64(u))
            }
            DataType::Time | DataType::TimeFsp(_) => {
                let fsp = match ty {
                    DataType::TimeFsp(p) => {
                        ensure!(*p <= 6 => DbError::SemanticError(format!("fsp {p} exceeds max 6")));
                        *p
                    }
                    _ => 0,
                };
                let us: i64 = match src {
                    Self::Time(u) => round_time_us_fsp(*u, fsp, truncate_fractional)?,
                    Self::Timestamp(u) => {
                        let dt = DateTime::<Utc>::from_timestamp_micros(*u).ok_or_else(|| oor("invalid timestamp".into()))?;
                        let raw_us = (dt.time().num_seconds_from_midnight() as i64) * 1_000_000 + (dt.time().nanosecond() / 1000) as i64;
                        round_time_us_fsp(raw_us, fsp, truncate_fractional)?
                    }
                    Self::String(s) => parse_time_str_us_fsp(s, fsp, truncate_fractional)?,
                    Self::Int64(n) => {
                        let neg = *n < 0;
                        let a = n.unsigned_abs();
                        let (h, m, s) = (a / 10000, (a / 100) % 100, a % 100);
                        ensure!(h <= 838 && m < 60 && s < 60 => oor(format!("TIME {n} out of range")));
                        let tot = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000;
                        ensure!(tot <= MAX_TIME_US => oor(format!("TIME {n} out of range")));
                        if neg { -tot } else { tot }
                    }
                    Self::UInt64(u) => {
                        let (h, m, s) = (*u / 10000, (*u / 100) % 100, *u % 100);
                        ensure!(h <= 838 && m < 60 && s < 60 => oor(format!("TIME {u} out of range")));
                        let tot = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000;
                        ensure!(tot <= MAX_TIME_US => oor(format!("TIME {u} out of range")));
                        tot
                    }
                    Self::Decimal(d) => {
                        ensure!(d.abs() < Decimal::from(10_000_000i64) => oor(format!("TIME {d} out of range")));
                        parse_time_str_us_fsp(&d.to_string(), fsp, truncate_fractional)?
                    }
                    Self::WideDecimal(bd) => {
                        let plain = bd.to_plain_string();
                        ensure!(bd_int_digits(bd) <= 7 => oor(format!("TIME {plain} out of range")));
                        parse_time_str_us_fsp(&plain, fsp, truncate_fractional)?
                    }
                    Self::Float64(f) => {
                        ensure!(f.is_finite() && f.abs() < 10_000_000.0 => oor(format!("TIME {f} out of range")));
                        let s = format!("{f:.9}");
                        parse_time_str_us_fsp(&s, fsp, truncate_fractional)?
                    }
                    _ => return Err(te()),
                };
                Ok(Self::Time(us))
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
                    "$smdb_date" => parse_date_str(t).ok().map(Self::Date),
                    "$smdb_timestamp" => parse_timestamp_str(s).ok().map(Self::Timestamp),
                    "$smdb_time" => parse_time_str_us(s).ok().map(Self::Time), _ => None,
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
            Self::Date(d) => CanonicalDatum::Date(*d), Self::Timestamp(t) => CanonicalDatum::Timestamp(*t), Self::Time(t) => CanonicalDatum::Time(*t), Self::Jsonb(j) => {
                let r = j.as_ref(); match r.tag() {
                    0 => CanonicalDatum::JsonNull, 1 | 2 => CanonicalDatum::Bool(r.tag() == 2),
                    3..=5 | 9 => CanonicalDatum::Num(r.as_canonical_num().unwrap_or(CanonicalNum::Nan)),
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
            (Self::Time(a), Self::Time(b)) => a.cmp(b),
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
    Timestamp(i64), Time(i64), JsonRaw(SemanticJsonbRef<'a>),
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
    <S, B> @copy Bool, Int64, Float64, Date, Timestamp, UInt64, Time; @all Null, Bool(bool), Int64(i64), Float64(f64), Decimal([u8; 16]), String(S),
         Bytes(B), Date(i32), Timestamp(i64), Jsonb(B), Enum(u16, S), UInt64(u64), WideDecimal(String), Time(i64),
}
impl Serialize for Datum {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        if !s.is_human_readable() { return self.to_wire().serialize(s); }
        match self {
            Self::Null => s.serialize_none(), Self::Bool(b) => s.serialize_bool(*b),
            Self::Int64(i) => s.serialize_i64(*i), Self::UInt64(u) => s.serialize_u64(*u),
            Self::Float64(f) => s.serialize_f64(*f), Self::Enum(_, v) | Self::String(v) => s.serialize_str(v),
            Self::Bytes(b) => s.serialize_str(&hex::encode(b)), Self::Jsonb(j) => j.serialize(s),
            Self::WideDecimal(_) | Self::Decimal(_) | Self::Date(_) | Self::Timestamp(_) | Self::Time(_) => {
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
fn validate_date_days(days: i32) -> DbResult<()> {
    let min_days = days_since_epoch(NaiveDate::from_ymd_opt(1000, 1, 1).unwrap());
    let max_days = days_since_epoch(NaiveDate::from_ymd_opt(9999, 12, 31).unwrap());
    ensure!((min_days..=max_days).contains(&days) => DbError::DataOutOfRange("DATE out of range (1000-01-01..=9999-12-31)".into()));
    Ok(())
}
/// Parse a MySQL `DATE` string (`YYYY-MM-DD`, `YYYY/MM/DD`, `YYYY.MM.DD`, `YYYYMMDD`)
/// and enforce `1000-01-01..=9999-12-31`.
pub fn parse_date_str(s: &str) -> DbResult<i32> {
    let t = s.trim();
    let nd = parse_relaxed_ymd(t)
        .or_else(|| {
            if t.len() == 8 && t.bytes().all(|b| b.is_ascii_digit()) {
                let y = t[0..4].parse::<i32>().ok()?;
                let mo = t[4..6].parse::<u32>().ok()?;
                let d = t[6..8].parse::<u32>().ok()?;
                NaiveDate::from_ymd_opt(y, mo, d)
            } else {
                None
            }
        })
        .ok_or_else(|| DbError::TypeError(format!("invalid DATE '{s}'")))?;
    ensure!((1000..=9999).contains(&nd.year()) => DbError::DataOutOfRange(format!("DATE '{s}' out of range (1000-01-01..=9999-12-31)")));
    Ok(days_since_epoch(nd))
}
fn parse_relaxed_ymd(s: &str) -> Option<NaiveDate> {
    let sep = if s.contains('-') {
        '-'
    } else if s.contains('/') {
        '/'
    } else if s.contains('.') {
        '.'
    } else {
        return None;
    };
    let mut parts = s.split(sep);
    let (ys, ms, ds) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some()
        || ys.len() != 4
        || !(1..=2).contains(&ms.len())
        || !(1..=2).contains(&ds.len())
        || !ys.bytes().all(|b| b.is_ascii_digit())
        || !ms.bytes().all(|b| b.is_ascii_digit())
        || !ds.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    let y = ys.parse::<i32>().ok()?;
    let mo = ms.parse::<u32>().ok()?;
    let d = ds.parse::<u32>().ok()?;
    NaiveDate::from_ymd_opt(y, mo, d)
}
/// Round or truncate a UTC/DATETIME microsecond timestamp to `fsp` (`0..=6`) fractional digits.
pub fn round_timestamp_us_fsp(us: i64, fsp: u8, truncate: bool) -> DbResult<i64> {
    ensure!(fsp <= 6 => DbError::SemanticError(format!("fsp {fsp} exceeds max 6")));
    if fsp == 6 {
        return Ok(us);
    }
    let u = 10_i64.pow(6 - u32::from(fsp));
    let rem = us.rem_euclid(u);
    let base = us
        .div_euclid(u)
        .checked_mul(u)
        .ok_or_else(|| DbError::DataOutOfRange("TIMESTAMP out of range".into()))?;
    let rounded = if !truncate && rem >= u / 2 {
        base.checked_add(u)
            .ok_or_else(|| DbError::DataOutOfRange("TIMESTAMP out of range".into()))?
    } else {
        base
    };
    ensure!(DateTime::<Utc>::from_timestamp_micros(rounded).is_some() => DbError::DataOutOfRange("TIMESTAMP out of range".into()));
    Ok(rounded)
}
fn round_secs_nanos_fsp(secs: i64, nanos: u32, fsp: u8, truncate: bool) -> DbResult<i64> {
    ensure!(fsp <= 6 => DbError::SemanticError(format!("fsp {fsp} exceeds max 6")));
    let unit_ns = 10_u32.pow(9 - u32::from(fsp));
    let rem = nanos % unit_ns;
    let mut q_ns = (nanos / unit_ns) * unit_ns;
    let mut s_adj = secs;
    if !truncate && rem >= unit_ns / 2 {
        q_ns += unit_ns;
        if q_ns >= 1_000_000_000 {
            q_ns -= 1_000_000_000;
            s_adj = s_adj
                .checked_add(1)
                .ok_or_else(|| DbError::DataOutOfRange("TIMESTAMP out of range".into()))?;
        }
    }
    let us = s_adj
        .checked_mul(1_000_000)
        .and_then(|v| v.checked_add(i64::from(q_ns / 1000)))
        .ok_or_else(|| DbError::DataOutOfRange("TIMESTAMP out of range".into()))?;
    ensure!(DateTime::<Utc>::from_timestamp_micros(us).is_some() => DbError::DataOutOfRange("TIMESTAMP out of range".into()));
    Ok(us)
}
fn finish_ts_parts(
    nd: NaiveDate,
    hms: (u32, u32, u32),
    frac_str: Option<&str>,
    fsp: u8,
    truncate: bool,
    orig: &str,
) -> DbResult<i64> {
    let (h, mi, sec) = hms;
    let bad = || DbError::TypeError(format!("invalid TIMESTAMP '{orig}'"));
    let oor = || DbError::DataOutOfRange(format!("TIMESTAMP '{orig}' out of range (1000-01-01..=9999-12-31)"));
    ensure!((1000..=9999).contains(&nd.year()) => oor());
    let nt = NaiveTime::from_hms_opt(h, mi, sec).ok_or_else(bad)?;
    let mut secs = nd.and_time(nt).and_utc().timestamp();
    let mut frac_us: i64 = 0;
    if let Some(fp) = frac_str {
        ensure!(!fp.is_empty() && fp.bytes().all(|b| b.is_ascii_digit()) => bad());
        let fb = fp.as_bytes();
        let take_n = fb.len().min(usize::from(fsp));
        let mut scaled = 0i64;
        for &b in &fb[..take_n] {
            scaled = scaled * 10 + i64::from(b - b'0');
        }
        for _ in take_n..usize::from(fsp) {
            scaled *= 10;
        }
        let unit = 10_i64.pow(6 - u32::from(fsp));
        frac_us = scaled * unit;
        if !truncate && fb.get(usize::from(fsp)).is_some_and(|&d| d >= b'5') {
            frac_us += unit;
            if frac_us >= 1_000_000 {
                frac_us -= 1_000_000;
                secs = secs.checked_add(1).ok_or_else(oor)?;
            }
        }
    }
    let us = secs
        .checked_mul(1_000_000)
        .and_then(|v| v.checked_add(frac_us))
        .ok_or_else(oor)?;
    let dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(oor)?;
    ensure!((1000..=9999).contains(&dt.year()) => oor());
    Ok(us)
}
/// Parse a MySQL timestamp/datetime string with direct `fsp` (`0..=6`) half-up rounding (or truncation).
/// Supports RFC3339, relaxed date delimiters (`-`/`/`/`.`), space/`T` separator, and compact
/// 8-digit (`YYYYMMDD`) / 14-digit (`YYYYMMDDHHMMSS[.frac]`) strings, enforcing `1000-01-01..=9999-12-31`.
pub fn parse_timestamp_str_fsp(s: &str, fsp: u8, truncate: bool) -> DbResult<i64> {
    ensure!(fsp <= 6 => DbError::SemanticError(format!("fsp {fsp} exceeds max 6")));
    let t = s.trim();
    let bad = || DbError::TypeError(format!("invalid TIMESTAMP '{s}'"));
    let oor = || DbError::DataOutOfRange(format!("TIMESTAMP '{s}' out of range (1000-01-01..=9999-12-31)"));
    if let Ok(dt) = DateTime::parse_from_rfc3339(t) {
        let utc = dt.with_timezone(&Utc);
        ensure!((1000..=9999).contains(&utc.year()) => oor());
        let us = round_secs_nanos_fsp(utc.timestamp(), utc.timestamp_subsec_nanos(), fsp, truncate)?;
        let out_dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(oor)?;
        ensure!((1000..=9999).contains(&out_dt.year()) => oor());
        return Ok(us);
    }
    // Compact 14-digit `YYYYMMDDHHMMSS[.frac]` or 8-digit `YYYYMMDD`
    let (main_part, compact_frac) = match t.split_once('.') {
        Some((m, f)) if m.len() == 14 && m.bytes().all(|b| b.is_ascii_digit()) => (m, Some(f)),
        _ => (t, None),
    };
    if main_part.len() == 14 && main_part.bytes().all(|b| b.is_ascii_digit()) {
        let y = main_part[0..4].parse::<i32>().map_err(|_| bad())?;
        let mo = main_part[4..6].parse::<u32>().map_err(|_| bad())?;
        let d = main_part[6..8].parse::<u32>().map_err(|_| bad())?;
        let h = main_part[8..10].parse::<u32>().map_err(|_| bad())?;
        let mi = main_part[10..12].parse::<u32>().map_err(|_| bad())?;
        let sec = main_part[12..14].parse::<u32>().map_err(|_| bad())?;
        let nd = NaiveDate::from_ymd_opt(y, mo, d).ok_or_else(bad)?;
        return finish_ts_parts(nd, (h, mi, sec), compact_frac, fsp, truncate, s);
    }
    if compact_frac.is_none() && t.len() == 8 && t.bytes().all(|b| b.is_ascii_digit()) {
        let y = t[0..4].parse::<i32>().map_err(|_| bad())?;
        let mo = t[4..6].parse::<u32>().map_err(|_| bad())?;
        let d = t[6..8].parse::<u32>().map_err(|_| bad())?;
        let nd = NaiveDate::from_ymd_opt(y, mo, d).ok_or_else(bad)?;
        return finish_ts_parts(nd, (0, 0, 0), None, fsp, truncate, s);
    }
    // Delimited `YYYY[-/.]MM[-/.]DD[( |T|t)HH:MM[:SS[.frac]]]`
    let split_pos = t.find(|c: char| c.is_ascii_whitespace() || c == 'T' || c == 't');
    let (date_str, time_opt) = match split_pos {
        Some(idx) => (&t[..idx], Some(t[idx + 1..].trim_start())),
        None => (t, None),
    };
    let nd = parse_relaxed_ymd(date_str).ok_or_else(bad)?;
    match time_opt {
        None => finish_ts_parts(nd, (0, 0, 0), None, fsp, truncate, s),
        Some(tp) => {
            if tp.is_empty() {
                return Err(bad());
            }
            let parts: Vec<&str> = tp.split(':').collect();
            ensure!(parts.len() == 2 || parts.len() == 3 => bad());
            let parse_u32_12 = |p: &str| -> DbResult<u32> {
                ensure!((1..=2).contains(&p.len()) && p.bytes().all(|b| b.is_ascii_digit()) => bad());
                p.parse::<u32>().map_err(|_| bad())
            };
            let h = parse_u32_12(parts[0])?;
            let mi = parse_u32_12(parts[1])?;
            let (sec, frac_str) = if parts.len() == 3 {
                if let Some((sp, fp)) = parts[2].split_once('.') {
                    (parse_u32_12(sp)?, Some(fp))
                } else {
                    (parse_u32_12(parts[2])?, None)
                }
            } else {
                (0, None)
            };
            finish_ts_parts(nd, (h, mi, sec), frac_str, fsp, truncate, s)
        }
    }
}
pub fn parse_timestamp_str(s: &str) -> DbResult<i64> {
    parse_timestamp_str_fsp(s, 6, false)
}
/// Round or truncate a signed `TIME` duration (microseconds) to `fsp` (`0..=6`) fractional digits,
/// enforcing MySQL's strict `±838:59:59.000000` bound.
pub fn round_time_us_fsp(us: i64, fsp: u8, truncate: bool) -> DbResult<i64> {
    ensure!(fsp <= 6 => DbError::SemanticError(format!("fsp {fsp} exceeds max 6")));
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let rounded_abs = if fsp == 6 {
        abs
    } else {
        let u = 10_u64.pow(6 - u32::from(fsp));
        if truncate {
            (abs / u) * u
        } else {
            ((abs + u / 2) / u) * u
        }
    };
    ensure!(rounded_abs <= MAX_TIME_US as u64 => DbError::DataOutOfRange("TIME out of range (±838:59:59.000000)".into()));
    Ok(if neg && rounded_abs > 0 { -(rounded_abs as i64) } else { rounded_abs as i64 })
}
/// Parse a MySQL `TIME` string (`[+|-]HH:MM[:SS[.fsp]]`, `[+|-]D HH[:MM[:SS[.fsp]]]`,
/// compact colon-less `[+|-][H]HHMMSS[.fsp]` / `MMSS` / `SS`, or DATETIME time extraction
/// `'YYYY-MM-DD HH:MM:SS[.fsp]'`) with half-up fractional rounding to `fsp` (`0..=6`) or truncation,
/// enforcing the strict MySQL cap of `±838:59:59.000000`.
pub fn parse_time_str_us_fsp(s: &str, fsp: u8, truncate: bool) -> DbResult<i64> {
    ensure!(fsp <= 6 => DbError::SemanticError(format!("fsp {fsp} exceeds max 6")));
    let t = s.trim();
    let bad = || DbError::TypeError(format!("invalid TIME '{s}'"));
    let oor = || DbError::DataOutOfRange(format!("TIME '{s}' out of range"));
    ensure!(!t.is_empty() => bad());
    // DATETIME string extraction (e.g. `'2024-01-15 12:34:56'`, `'2024/01/15 12:34:56.5'`, `'2024-01-15T12:34:56'`)
    if !t.starts_with(['-', '+'])
        && let Some(sp) = t.find(|c: char| c.is_ascii_whitespace() || c == 'T' || c == 't')
        && t[..sp].contains(['-', '/', '.'])
    {
        let ts_us = parse_timestamp_str_fsp(t, fsp, truncate)?;
        return Ok(ts_us.rem_euclid(86_400_000_000));
    }
    let (neg, rest) = if let Some(r) = t.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = t.strip_prefix('+') {
        (false, r)
    } else {
        (false, t)
    };
    ensure!(!rest.is_empty() && !rest.as_bytes()[0].is_ascii_whitespace() => bad());
    let mut ws = rest.split_ascii_whitespace();
    let first = ws.next().ok_or_else(bad)?;
    let (days, time_part) = match (ws.next(), ws.next()) {
        (None, None) => (None, first),
        (Some(tp), None) => {
            ensure!(!first.is_empty() && first.bytes().all(|b| b.is_ascii_digit()) => bad());
            let d: u64 = first.parse().map_err(|_| oor())?;
            (Some(d), tp)
        }
        _ => return Err(bad()),
    };
    let (h, m, sec, frac_str) = if days.is_none() && !time_part.contains(':') {
        // Compact colon-less format: `[H]HHMMSS[.frac]` / `MMSS[.frac]` / `SS[.frac]`
        let (digits, fp) = match time_part.split_once('.') {
            Some((dp, fp)) => {
                ensure!(!fp.is_empty() && fp.bytes().all(|b| b.is_ascii_digit()) => bad());
                (dp, Some(fp))
            }
            None => (time_part, None),
        };
        ensure!(!digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) => bad());
        let n: u64 = digits.parse().map_err(|_| oor())?;
        (n / 10000, (n / 100) % 100, n % 100, fp)
    } else {
        let parts: Vec<&str> = time_part.split(':').collect();
        let valid_part_count = if days.is_some() {
            (1..=3).contains(&parts.len())
        } else {
            parts.len() == 2 || parts.len() == 3
        };
        ensure!(valid_part_count => bad());
        let parse_u64_digits = |p: &str| -> DbResult<u64> {
            ensure!(!p.is_empty() && p.bytes().all(|b| b.is_ascii_digit()) => bad());
            p.parse::<u64>().map_err(|_| oor())
        };
        let h_raw = parse_u64_digits(parts[0])?;
        let m = if parts.len() >= 2 { parse_u64_digits(parts[1])? } else { 0 };
        let (sec, frac_str) = if parts.len() == 3 {
            if let Some((sp, fp)) = parts[2].split_once('.') {
                ensure!(!fp.is_empty() && fp.bytes().all(|b| b.is_ascii_digit()) => bad());
                (parse_u64_digits(sp)?, Some(fp))
            } else {
                (parse_u64_digits(parts[2])?, None)
            }
        } else {
            (0, None)
        };
        let h = if let Some(d) = days {
            ensure!(h_raw < 24 => oor());
            d.checked_mul(24).and_then(|v| v.checked_add(h_raw)).ok_or_else(oor)?
        } else {
            h_raw
        };
        (h, m, sec, frac_str)
    };
    ensure!(h <= 838 && m < 60 && sec < 60 => oor());
    let mut total_abs = (h * 3600 + m * 60 + sec) * 1_000_000;
    if let Some(fp) = frac_str {
        let fb = fp.as_bytes();
        let take_n = fb.len().min(usize::from(fsp));
        let mut frac_scaled = 0u64;
        for &b in &fb[..take_n] {
            frac_scaled = frac_scaled * 10 + u64::from(b - b'0');
        }
        for _ in take_n..usize::from(fsp) {
            frac_scaled *= 10;
        }
        let unit = 10_u64.pow(6 - u32::from(fsp));
        total_abs = total_abs.saturating_add(frac_scaled * unit);
        if !truncate && fb.get(usize::from(fsp)).is_some_and(|&d| d >= b'5') {
            total_abs = total_abs.saturating_add(unit);
        }
    }
    ensure!(total_abs <= MAX_TIME_US as u64 => oor());
    Ok(if neg && total_abs > 0 { -(total_abs as i64) } else { total_abs as i64 })
}
pub fn parse_time_str_us(s: &str) -> DbResult<i64> {
    parse_time_str_us_fsp(s, 6, false)
}
pub fn format_time_us(us: i64, fsp: Option<u8>) -> String {
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let total_secs = abs / 1_000_000;
    let frac = (abs % 1_000_000) as u32;
    let (h, m, s) = (total_secs / 3600, (total_secs % 3600) / 60, total_secs % 60);
    let sign = if neg && abs > 0 { "-" } else { "" };
    match fsp {
        Some(0) => format!("{sign}{h:02}:{m:02}:{s:02}"),
        Some(p) if p <= 6 => { let val = frac / 10u32.pow(6 - u32::from(p)); let w = p as usize; format!("{sign}{h:02}:{m:02}:{s:02}.{val:0w$}") }
        _ if frac == 0 => format!("{sign}{h:02}:{m:02}:{s:02}"),
        _ => format!("{sign}{h:02}:{m:02}:{s:02}.{frac:06}"),
    }
}
/// Compares `Date`/`Timestamp`/`Time` values against each other or valid ISO temporal strings.
/// Returns `None` if the operands are not a cross-type temporal comparison or the string is not a valid temporal literal.
#[inline]
pub fn cmp_temporal_pair(a: &Datum, b: &Datum) -> Option<Ordering> {
    const DAY_US: i64 = 86_400_000_000;
    fn cmp_date_str(d: i32, s: &str) -> Option<Ordering> {
        let t = s.trim();
        if let Ok(rhs_d) = parse_date_str(t) {
            return Some(d.cmp(&rhs_d));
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
        (Datum::Time(a), Datum::Time(b)) => Some(a.cmp(b)),
        (Datum::Time(us), Datum::String(s)) => parse_time_str_us(s).ok().map(|rhs| us.cmp(&rhs)),
        (Datum::String(s), Datum::Time(us)) => parse_time_str_us(s).ok().map(|lhs| lhs.cmp(us)),
        _ => None,
    }
}
