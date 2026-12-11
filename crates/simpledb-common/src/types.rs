use std::cmp::{Ordering, Reverse}; use std::fmt; use std::hash::{Hash, Hasher}; use bytes::Bytes;
use chrono::{DateTime, NaiveDate, NaiveDateTime, Utc}; use rust_decimal::Decimal; use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize}; use uuid::Uuid; use crate::error::{DbError, DbResult}; use crate::jsonb::{Jsonb, SemanticJsonbRef};
pub type TenantId = u64; pub type DatabaseId = u32; pub type TableId = u32; pub type IndexId = u32;
pub type PathId = u32; pub type Lsn = u64; pub type Epoch = u64; pub type TxId = Uuid;
pub type Row = Vec<Datum>; pub type RowBatch = Vec<Row>;
pub const DEFAULT_TENANT_ID: TenantId = 1; pub const DEFAULT_TENANT_SLUG: &str = "default"; pub const DEFAULT_DATABASE: &str = "default";
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TxToken { pub cell_id: String, pub writer_epoch: Epoch, pub tx_id: TxId }
impl TxToken {
    pub fn new(cell_id: impl Into<String>, writer_epoch: Epoch, tx_id: TxId) -> Self { Self { cell_id: cell_id.into(), writer_epoch, tx_id } }
    pub fn encode(&self) -> String { format!("{}.{}.{}", self.cell_id, self.writer_epoch, self.tx_id) }
    pub fn decode(raw: &str) -> DbResult<Self> {
        let mut p = raw.rsplitn(3, '.');
        match (p.next(), p.next(), p.next()) {
            (Some(id), Some(e), Some(c)) if !c.is_empty() => Ok(Self {
                cell_id: c.into(),
                writer_epoch: e.parse().map_err(|_| DbError::TransactionNotFound(format!("invalid tx token epoch: {raw}")))?,
                tx_id: Uuid::parse_str(id).map_err(|_| DbError::TransactionNotFound(format!("invalid tx token uuid: {raw}")))?,
            }),
            _ => Ok(Self {
                cell_id: DEFAULT_DATABASE.into(),
                writer_epoch: 0,
                tx_id: Uuid::parse_str(raw).map_err(|_| DbError::TransactionNotFound(format!("invalid tx token: {raw}")))?,
            }),
        }
    } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum ApiKeyRole { ReadWrite, ReadOnly }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum TenantStatus { Active, Suspended, Deleting, MigratingReadOnly }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)] #[serde(rename_all = "snake_case")] pub enum IsolationLevel { #[default] RepeatableRead, StrictSnapshot, ReadCommitted }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)] #[serde(rename_all = "snake_case")] pub enum Durability { #[default] Sync, Async }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)] #[serde(rename_all = "snake_case")] pub enum ReadPreference { #[default] Auto, Primary, Replica, ReplicaPrefer }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)] #[serde(rename_all = "snake_case")] pub enum NodeRole { Primary, Replica, Router }
impl fmt::Display for NodeRole { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(match self { Self::Primary => "primary", Self::Replica => "replica", Self::Router => "router" }) } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Privilege { Select, Insert, Update, Delete, Ddl, Admin }
fn default_rbac_wildcard() -> String { "*".into() }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RbacGrant {
    #[serde(default = "default_rbac_wildcard")] pub database: String,
    #[serde(default = "default_rbac_wildcard")] pub table: String,
    pub privileges: Vec<Privilege>,
}
impl RbacGrant {
    pub fn all() -> Self { Self { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Ddl, Privilege::Admin] } }
    pub fn read_only() -> Self { Self { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select] } }
    pub fn matches_db(&self, db: &str) -> bool { rbac_pattern_matches(&self.database, db) }
    pub fn matches_table(&self, db: &str, tbl: &str) -> bool { self.matches_db(db) && rbac_pattern_matches(&self.table, tbl) }
    pub fn allows(&self, priv_req: Privilege) -> bool { self.privileges.contains(&Privilege::Admin) || self.privileges.contains(&priv_req) }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RbacRole { pub name: String, pub grants: Vec<RbacGrant> }
pub fn is_rbac_wildcard(pattern: &str) -> bool {
    let p = pattern.trim();
    !p.is_empty() && p.bytes().all(|b| b == b'*')
}
pub fn rbac_pattern_matches(pattern: &str, value: &str) -> bool {
    let p = pattern.trim();
    if p.is_empty() { return false; }
    if p.bytes().all(|b| b == b'*') { return true; }
    let pl = p.to_ascii_lowercase(); let vl = value.to_ascii_lowercase();
    if !pl.contains('*') { return pl == vl; }
    let parts: Vec<&str> = pl.split('*').collect();
    let mut rest = vl.as_str();
    if let Some(first) = parts.first() && !first.is_empty() {
        let Some(r) = rest.strip_prefix(first) else { return false; };
        rest = r;
    }
    if let Some(last) = parts.last() && parts.len() > 1 && !last.is_empty() {
        let Some(r) = rest.strip_suffix(last) else { return false; };
        rest = r;
    }
    for mid in &parts[1..parts.len().saturating_sub(1)] {
        if mid.is_empty() { continue; }
        let Some(pos) = rest.find(mid) else { return false; };
        rest = &rest[pos + mid.len()..];
    }
    true
}
pub fn is_builtin_rbac_role(name: &str) -> bool { expand_builtin_rbac_role(name).is_some() }
pub fn expand_builtin_rbac_role(name: &str) -> Option<Vec<RbacGrant>> {
    match name.trim().to_ascii_lowercase().as_str() {
        "reader" | "read_only" | "readonly" | "viewer" => Some(vec![RbacGrant::read_only()]),
        "writer" | "dml" => Some(vec![RbacGrant { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete] }]),
        "ddl" | "ddl_admin" | "read_write" | "readwrite" => Some(vec![RbacGrant { database: "*".into(), table: "*".into(), privileges: vec![Privilege::Select, Privilege::Insert, Privilege::Update, Privilege::Delete, Privilege::Ddl] }]),
        "admin" | "owner" | "simpledb_admin" => Some(vec![RbacGrant::all()]),
        _ => None,
    }
}
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct TenantQuota {
    pub max_qps: u32, pub max_write_qps: u32, pub max_concurrent_queries: u32, pub max_active_txns: u32,
    pub max_query_timeout_ms: u64, pub max_scan_rows: u64, pub max_storage_bytes: u64,
    pub max_query_memory_bytes: u64, pub max_tenant_memory_bytes: u64,
}
impl Default for TenantQuota {
    fn default() -> Self { Self { max_qps: 10_000_000, max_write_qps: 5_000_000, max_concurrent_queries: 1024, max_active_txns: 1024, max_query_timeout_ms: 30_000, max_scan_rows: 1_000_000, max_storage_bytes: 100 << 30, max_query_memory_bytes: 64 << 20, max_tenant_memory_bytes: 256 << 20 } }
    }
#[derive(Debug, Clone)]
pub struct TenantContext {
    pub tenant_id: TenantId, pub tenant_slug: String, pub role: ApiKeyRole, pub quota: TenantQuota,
    pub migrating_read_only: bool, pub principal: String, pub rbac_roles: Vec<String>, pub grants: Vec<RbacGrant>,
    pub enforce_rbac: bool,
}
impl TenantContext {
    pub fn default_tenant() -> Self { Self { tenant_id: DEFAULT_TENANT_ID, tenant_slug: DEFAULT_TENANT_SLUG.into(), role: ApiKeyRole::ReadWrite, quota: TenantQuota::default(), migrating_read_only: false, principal: "default".into(), rbac_roles: Vec::new(), grants: Vec::new(), enforce_rbac: false } }
    pub fn is_read_only(&self) -> bool { self.role == ApiKeyRole::ReadOnly || self.migrating_read_only }
    pub fn has_custom_grants(&self) -> bool { self.enforce_rbac || !self.grants.is_empty() || !self.rbac_roles.is_empty() }
    pub fn check_privilege(&self, database: &str, table: Option<&str>, priv_req: Privilege) -> DbResult<()> {
        if priv_req != Privilege::Select && (self.migrating_read_only || self.role == ApiKeyRole::ReadOnly) {
            return Err(DbError::ReadOnly);
        }
        if database.eq_ignore_ascii_case("information_schema") && priv_req == Privilege::Select {
            return Ok(());
        }
        if !self.has_custom_grants() { return Ok(()); }
        let ok = self.grants.iter().any(|g| {
            if !g.allows(priv_req) { return false; }
            match table {
                Some(t) => g.matches_table(database, t),
                None => g.matches_db(database) && (priv_req == Privilege::Select || is_rbac_wildcard(&g.table)),
            }
        });
        if ok { Ok(()) } else {
            let target = match table { Some(t) => format!("{database}.{t}"), None => database.to_string() };
            Err(DbError::Forbidden(format!("principal '{}' lacks {:?} privilege on '{}'", self.principal, priv_req, target)))
        }
    }
    pub fn can_see_database(&self, database: &str) -> bool {
        if !self.has_custom_grants() { return true; }
        self.grants.iter().any(|g| g.matches_db(database) && !g.privileges.is_empty())
    }
    pub fn can_see_table(&self, database: &str, table: &str) -> bool {
        if !self.has_custom_grants() { return true; }
        self.grants.iter().any(|g| g.matches_table(database, table) && !g.privileges.is_empty())
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, Default)] #[serde(rename_all = "snake_case")]
pub enum Collation { #[default] Utf8mb4Bin, Utf8mb4GeneralCi, Utf8mb4UnicodeCi, MysqlGeneralCi, GbkChineseCi }
impl Collation { pub fn from_name(n: &str) -> Self { let l = n.trim().trim_matches('`').trim_matches('\'').to_ascii_lowercase();
        if l == "gbk_chinese_ci" { Self::GbkChineseCi } else if l.ends_with("general_ci") { Self::MysqlGeneralCi } else if l.contains("unicode_ci") { Self::Utf8mb4UnicodeCi } else if l.contains("_ci") { Self::Utf8mb4GeneralCi } else { Self::Utf8mb4Bin }
        }
    #[inline] pub fn is_case_insensitive(self) -> bool { !matches!(self, Self::Utf8mb4Bin) }
    pub fn sql_name(self) -> &'static str { match self { Self::GbkChineseCi => "gbk_chinese_ci", Self::MysqlGeneralCi => "utf8mb4_general_ci", Self::Utf8mb4Bin => "utf8mb4_bin", Self::Utf8mb4GeneralCi => "utf8mb4_general_ci", Self::Utf8mb4UnicodeCi => "utf8mb4_unicode_ci" } }
    }
#[inline] pub fn cmp_str_ci(a: &str, b: &str) -> Ordering { if a.is_ascii() && b.is_ascii() {
        for (x, y) in a.bytes().zip(b.bytes()) { let c = x.to_ascii_lowercase().cmp(&y.to_ascii_lowercase()); if c != Ordering::Equal { return c; } }
        return a.len().cmp(&b.len()); } a.chars().flat_map(char::to_lowercase).cmp(b.chars().flat_map(char::to_lowercase)) }
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType { Boolean, TinyInt, SmallInt, Int, BigInt, Float, Double, Decimal { precision: u8, scale: u8 }, Varchar(Option<u32>), Text, Blob, Date, DateTime, Timestamp, Json, TimestampFsp(u8), DateTimeFsp(u8), UnsignedTinyInt, UnsignedSmallInt, UnsignedInt, UnsignedBigInt, Enum(Vec<String>) }
impl fmt::Display for DataType { fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { match self {
            Self::TimestampFsp(p) => write!(f,"TIMESTAMP({p})"), Self::DateTimeFsp(p) => write!(f,"DATETIME({p})"),
            Self::UnsignedTinyInt => f.write_str("TINYINT UNSIGNED"), Self::UnsignedSmallInt => f.write_str("SMALLINT UNSIGNED"),
            Self::UnsignedInt => f.write_str("INT UNSIGNED"), Self::UnsignedBigInt => f.write_str("BIGINT UNSIGNED"),
            Self::Enum(members) => write!(f, "ENUM({})", members.iter().map(|s| format!("'{}'", s.replace('\\', "\\\\").replace('\'', "''"))).collect::<Vec<_>>().join(",")),
            Self::Boolean => f.write_str("BOOLEAN"), Self::TinyInt => f.write_str("TINYINT"), Self::SmallInt => f.write_str("SMALLINT"),
            Self::Int => f.write_str("INT"), Self::BigInt => f.write_str("BIGINT"), Self::Float => f.write_str("FLOAT"), Self::Double => f.write_str("DOUBLE"),
            Self::Decimal { precision, scale } => write!(f, "DECIMAL({precision},{scale})"), Self::Varchar(Some(n)) => write!(f, "VARCHAR({n})"),
            Self::Varchar(None) => f.write_str("VARCHAR"), Self::Text => f.write_str("TEXT"), Self::Blob => f.write_str("BLOB"),
            Self::Date => f.write_str("DATE"), Self::DateTime => f.write_str("DATETIME"), Self::Timestamp => f.write_str("TIMESTAMP"), Self::Json => f.write_str("JSON"),
            } } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)] pub enum FinNum { Dec(Decimal), Dyadic(u64) }
#[inline] fn decode_f64_dyadic(f: f64) -> (bool, u64, i32) { let bits = f.to_bits();
    let (sign, exp_bits, frac) = ((bits >> 63) != 0, ((bits >> 52) & 0x7ff) as i32, bits & ((1u64 << 52) - 1));
    let (mut m, mut e) = if exp_bits > 0 { ((1u64 << 52) | frac, exp_bits - 1075) } else { (frac, -1074) };
    let tz = m.trailing_zeros(); m >>= tz; e += tz as i32; (sign, m, e) }
#[inline] fn u256_shl(v: u128, sh: u32) -> [u64; 4] {
    let (mut out, w, b, lo, hi) = ([0u64; 4], (sh / 64) as usize, sh % 64, v as u64, (v >> 64) as u64); if w < 4 { out[w] |= lo << b; }
    if b == 0 { if w + 1 < 4 { out[w + 1] |= hi; } } else { if w + 1 < 4 { out[w + 1] |= (lo >> (64 - b)) | (hi << b); }
        if w + 2 < 4 { out[w + 2] |= hi >> (64 - b); } } out }
fn cmp_pos_f64_dec(f: f64, d: Decimal) -> Ordering { if f >= 79_228_162_514_264_337_593_543_950_336.0 { return Ordering::Greater; }
    if f < 1e-29 { return Ordering::Less; } let ((_, m_f, e), (m_d, s)) = (decode_f64_dyadic(f), (d.mantissa().unsigned_abs(), d.scale()));
    let (lhs_base, shift) = ((m_f as u128) * 5u128.pow(s), e + s as i32);
    let (lhs, rhs) = if shift >= 0 { (u256_shl(lhs_base, shift as u32), u256_shl(m_d, 0)) } else { (u256_shl(lhs_base, 0), u256_shl(m_d, (-shift) as u32)) };
    for i in (0..4).rev() { match lhs[i].cmp(&rhs[i]) { Ordering::Equal => {} o => return o } } Ordering::Equal }
impl Ord for FinNum { fn cmp(&self, o: &Self) -> Ordering { match (*self, *o) { (Self::Dec(a), Self::Dec(b)) => a.cmp(&b),
            (Self::Dyadic(a), Self::Dyadic(b)) => f64::from_bits(a).total_cmp(&f64::from_bits(b)),
            (Self::Dyadic(fb), Self::Dec(d)) => { let f = f64::from_bits(fb); if f < 0.0 { cmp_pos_f64_dec(-f, -d).reverse() } else { cmp_pos_f64_dec(f, d) } }
            (Self::Dec(d), Self::Dyadic(fb)) => { let f = f64::from_bits(fb); if f < 0.0 { cmp_pos_f64_dec(-f, -d) } else { cmp_pos_f64_dec(f, d).reverse() } }
            } } }
impl PartialOrd for FinNum { #[inline] fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) } }
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CanonicalNum { NegInf, NegHuge(Reverse<u64>), NegFin(FinNum), NegTiny(Reverse<u64>), Zero, PosTiny(u64), PosFin(FinNum), PosHuge(u64), PosInf, Nan }
impl CanonicalNum {
    #[inline] pub fn from_i64(i: i64) -> Self { if i == 0 { Self::Zero } else if i < 0 { Self::NegFin(FinNum::Dec(Decimal::from(i))) } else { Self::PosFin(FinNum::Dec(Decimal::from(i))) } }
    #[inline] pub fn from_decimal(d: Decimal) -> Self { let n = d.normalize(); if n.is_zero() { Self::Zero } else if n.is_sign_negative() { Self::NegFin(FinNum::Dec(n)) } else { Self::PosFin(FinNum::Dec(n)) } }
    pub fn from_f64(f: f64) -> Self {
        if f.is_nan() { return Self::Nan; } else if f == 0.0 { return Self::Zero; } else if f == f64::NEG_INFINITY { return Self::NegInf; } else if f == f64::INFINITY { return Self::PosInf; }
        let af = f.abs();
        if af >= 79_228_162_514_264_337_593_543_950_336.0 { return if f < 0.0 { Self::NegHuge(Reverse(af.to_bits())) } else { Self::PosHuge(af.to_bits()) }; }
        if af < 1e-29 { return if f < 0.0 { Self::NegTiny(Reverse(af.to_bits())) } else { Self::PosTiny(af.to_bits()) }; }
        const MAX_M: u128 = (1u128 << 96) - 1; let (sign, m, e) = decode_f64_dyadic(f);
        let dec = if (0..=95).contains(&e) { (m as u128).checked_shl(e as u32).filter(|&v| v <= MAX_M).map(|v| Decimal::from_i128_with_scale(if sign { -(v as i128) } else { v as i128 }, 0).normalize()) }
        else if (-28..0).contains(&e) { let s = (-e) as u32; (m as u128).checked_mul(5u128.pow(s)).filter(|&v| v <= MAX_M).map(|v| Decimal::from_i128_with_scale(if sign { -(v as i128) } else { v as i128 }, s).normalize()) }
        else { None }; let fin = dec.map_or_else(|| FinNum::Dyadic(f.to_bits()), FinNum::Dec);
        if sign { Self::NegFin(fin) } else { Self::PosFin(fin) } } }
#[derive(Debug, Clone)]
pub enum Datum { Null, Bool(bool), Int64(i64), Float64(f64), Decimal(Decimal), String(String), Bytes(Bytes), Date(i32), Timestamp(i64), Jsonb(Jsonb), Enum(u16, String), UInt64(u64), WideDecimal(bigdecimal::BigDecimal) }
impl Datum {
    #[inline] pub fn is_null(&self) -> bool { matches!(self, Self::Null) }
    pub fn as_bool(&self) -> Option<bool> { match self { Self::WideDecimal(d) => Some(*d != 0), Self::UInt64(u) => Some(*u != 0), Self::Bool(b) => Some(*b), Self::Int64(i) => Some(*i != 0), Self::Float64(f) => Some(*f != 0.0), Self::Decimal(d) => Some(!d.is_zero()), _ => None } }
    pub fn as_i64(&self) -> Option<i64> { match self { Self::WideDecimal(d) => d.to_i64(), Self::UInt64(u) => i64::try_from(*u).ok(), Self::Int64(i) => Some(*i), Self::Bool(b) => Some(i64::from(*b)), Self::Float64(f) => Some(*f as i64), Self::Decimal(d) => d.to_i64(), Self::String(s) => s.trim().parse().ok(), _ => None } }
    pub fn as_f64(&self) -> Option<f64> { match self { Self::WideDecimal(d) => d.to_f64(), Self::UInt64(u) => Some(*u as f64), Self::Float64(f) => Some(*f), Self::Int64(i) => Some(*i as f64), Self::Decimal(d) => d.to_f64(), Self::Bool(b) => Some(f64::from(*b)), Self::String(s) => s.trim().parse().ok(), _ => None } }
    pub fn as_decimal(&self) -> Option<Decimal> { match self { Self::UInt64(u) => Some(Decimal::from(*u)), Self::Decimal(d) => Some(*d), Self::Int64(i) => Some(Decimal::from(*i)), Self::Float64(f) => Decimal::try_from(*f).ok(), Self::String(s) => { let t = s.trim(); t.parse().ok().or_else(|| Decimal::from_scientific(t).ok()) }, Self::Bool(b) => Some(Decimal::from(i64::from(*b))), _ => None } }
    pub fn exact_decimal(d: bigdecimal::BigDecimal) -> Self {
        let text = d.to_plain_string();
        Decimal::from_str_exact(&text).map(Self::Decimal).unwrap_or(Self::WideDecimal(d))
    }
    pub fn as_big_decimal(&self) -> Option<bigdecimal::BigDecimal> {
        match self {
            Self::WideDecimal(d) => Some(d.clone()),
            Self::Float64(f) => bigdecimal::BigDecimal::try_from(*f).ok(),
            Self::Int64(i) => Some((*i).into()), Self::UInt64(i) => Some((*i).into()),
            Self::String(s) => s.trim().parse().ok(),
            _ => self.as_decimal()?.to_string().parse().ok(),
        }
    }
    pub fn as_str(&self) -> Option<&str> { match self { Self::String(s) | Self::Enum(_,s) => Some(s.as_str()), _ => None } }
    pub fn to_string_lossy(&self) -> Option<String> { Some(match self {
            Self::Null => return None, Self::Bool(b) => if *b { "1" } else { "0" }.into(), Self::Int64(i) => i.to_string(),
            Self::Float64(f) => f.to_string(), Self::WideDecimal(d) => d.to_plain_string(), Self::UInt64(u) => u.to_string(), Self::Enum(_, label) => label.clone(), Self::Decimal(d) => d.to_string(), Self::String(s) => s.clone(),
            Self::Bytes(b) => String::from_utf8_lossy(b).into_owned(), Self::Jsonb(j) => j.as_ref().to_json_string(),
            Self::Date(d) => NaiveDate::from_ymd_opt(1970, 1, 1)?.checked_add_signed(chrono::Duration::days(*d as i64))?.format("%Y-%m-%d").to_string(),
            Self::Timestamp(us) => DateTime::<Utc>::from_timestamp_micros(*us)?.format("%Y-%m-%d %H:%M:%S%.6f").to_string(), }) }
    pub fn cast_to(&self, ty: &DataType) -> DbResult<Datum> { if self.is_null() { return Ok(Datum::Null); }
        let inner = match self { Self::Jsonb(j) if !matches!(ty, DataType::Json | DataType::Blob | DataType::Varchar(_) | DataType::Text) => Some(j.as_ref().to_datum()), _ => None };
        let src = inner.as_ref().unwrap_or(self); let te = || DbError::TypeError(format!("cannot cast {self:?} to {ty}")); match ty {
            DataType::Enum(members) => {
                let idx = match src {
                    Self::Int64(n) => usize::try_from(*n).ok().and_then(|n| n.checked_sub(1)),
                    value => value.as_str().and_then(|s| members.iter().position(|m| m == s)),
                };
                let i = idx.filter(|&i| i < members.len()).ok_or_else(te)?;
                Ok(Self::Enum((i + 1) as u16, members[i].clone()))
            }
            DataType::UnsignedTinyInt | DataType::UnsignedSmallInt | DataType::UnsignedInt | DataType::UnsignedBigInt => {
                let max = match ty { DataType::UnsignedTinyInt => u8::MAX as u64, DataType::UnsignedSmallInt => u16::MAX as u64, DataType::UnsignedInt => u32::MAX as u64, _ => u64::MAX };
                let n = src.as_big_decimal().ok_or_else(te)?.round(0).to_u64().filter(|&n| n <= max)
                    .ok_or_else(|| DbError::DataOutOfRange(format!("{src:?} outside {ty} range")))?;
                Ok(if matches!(ty,DataType::UnsignedBigInt) { Self::UInt64(n) } else { Self::Int64(n as i64) })
            }
            DataType::Decimal { precision, scale } if *precision > 28 || matches!(src, Self::WideDecimal(_)) => {
                let d = src.as_big_decimal().ok_or_else(te)?;
                if d != 0 && d.digits() as i128 - i128::from(d.fractional_digit_count()) > i128::from(precision-scale) {
                    return Err(DbError::DataOutOfRange(format!("decimal outside {ty} range")));
                }
                let rounded = d.with_scale_round(i64::from(*scale), bigdecimal::RoundingMode::HalfUp);
                if rounded.digits() > u64::from(*precision) { return Err(DbError::DataOutOfRange(format!("decimal outside {ty} range"))); }
                Ok(if *precision > 29 { Self::WideDecimal(rounded) } else { Self::exact_decimal(rounded) })
            }
            DataType::Boolean => match src {
            Self::String(s) => match s.trim().to_ascii_lowercase().as_str() { "true" | "1" | "yes" => Ok(Self::Bool(true)), "false" | "0" | "no" => Ok(Self::Bool(false)), _ => Err(te()) },
            o => o.as_bool().map(Self::Bool).ok_or_else(te), },
            DataType::TinyInt | DataType::SmallInt | DataType::Int | DataType::BigInt => {
            let oor = |x: &dyn fmt::Display| DbError::DataOutOfRange(format!("{x} out of {ty} range")); let v = match src {
            Self::UInt64(u) => i64::try_from(*u).map_err(|_| oor(u))?, Self::WideDecimal(d) => d.round(0).to_i64().ok_or_else(|| oor(d))?, Self::Int64(i) => *i, Self::Bool(b) => i64::from(*b),
            Self::Float64(f) => { let r = f.round(); if !f.is_finite() || r < (i64::MIN as f64) || r >= 9_223_372_036_854_775_808.0 { return Err(oor(f)); } r as i64 }
            Self::Decimal(d) => d.round().to_i64().ok_or_else(|| oor(d))?, Self::String(s) => { let t = s.trim();
            if let Ok(i) = t.parse::<i64>() { i }
            else if let Ok(d) = t.parse::<Decimal>().or_else(|_| Decimal::from_scientific(t)) { d.round().to_i64().ok_or_else(|| oor(&t))? }
            else if matches!(t.parse::<f64>(), Ok(f) if f.is_finite()) { return Err(oor(&t)); } else { return Err(te()); } }
            _ => return Err(te()), };
            let (lo, hi) = match ty { DataType::TinyInt => (i8::MIN as i64, i8::MAX as i64), DataType::SmallInt => (i16::MIN as i64, i16::MAX as i64), DataType::Int => (i32::MIN as i64, i32::MAX as i64), _ => (i64::MIN, i64::MAX) };
            if v < lo || v > hi { return Err(oor(&v)); } Ok(Self::Int64(v)) }
            DataType::Float | DataType::Double => src.as_f64().map(Self::Float64).ok_or_else(te),
            DataType::Decimal { precision, scale } => {
                let rounded = src.as_decimal().ok_or_else(te)?.round_dp(*scale as u32);
                let max_int_digits = precision.saturating_sub(*scale) as usize;
                let int_part = rounded.abs().trunc().to_u128().ok_or_else(|| DbError::DataOutOfRange(format!("{rounded} out of DECIMAL({precision}, {scale}) range")))?;
                if max_int_digits == 0 {
                    if int_part != 0 { return Err(DbError::DataOutOfRange(format!("{rounded} out of DECIMAL({precision}, {scale}) range"))); }
                } else if int_part > 0 {
                    let (mut digits, mut x) = (0usize, int_part);
                    while x > 0 { x /= 10; digits += 1; }
                    if digits > max_int_digits { return Err(DbError::DataOutOfRange(format!("{rounded} out of DECIMAL({precision}, {scale}) range"))); }
                }
                Ok(Self::Decimal(rounded))
            }
            DataType::Varchar(max) => {
            let s = match self { Self::Jsonb(j) => j.as_ref().unquote(), o => o.to_string_lossy().unwrap_or_default() };
            if let Some(lim) = max && s.chars().count() > *lim as usize { return Err(DbError::DataOutOfRange(format!("string length exceeds VARCHAR({lim})"))); }
            Ok(Self::String(s)) }
            DataType::Text => Ok(Self::String(match self { Self::Jsonb(j) => j.as_ref().unquote(), o => o.to_string_lossy().unwrap_or_default() })),
            DataType::Blob => Ok(Self::Bytes(match self { Self::Bytes(b) => b.clone(), Self::String(s) => Bytes::from(s.as_bytes().to_vec()), Self::Jsonb(j) => j.as_bytes().clone(), _ => Bytes::from(self.to_string_lossy().unwrap_or_default().into_bytes()) })),
            DataType::Date => { let ep = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap(); match src { Self::Date(d) => Ok(Self::Date(*d)),
            Self::Timestamp(us) => Ok(Self::Date((DateTime::<Utc>::from_timestamp_micros(*us).ok_or_else(|| DbError::DataOutOfRange("invalid timestamp".into()))?.date_naive() - ep).num_days() as i32)),
            Self::String(s) => Ok(Self::Date((NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d").map_err(|_| DbError::TypeError(format!("invalid DATE '{s}'")))? - ep).num_days() as i32)),
            _ => Err(te()), } } DataType::TimestampFsp(p) | DataType::DateTimeFsp(p) => {
                let Self::Timestamp(us) = src.cast_to(&DataType::Timestamp)? else { return Err(te()) };
                let unit = 10_i64.pow(6 - u32::from(*p));
                Ok(Self::Timestamp(us.div_euclid(unit)*unit))
            }
            DataType::DateTime | DataType::Timestamp => match src {
            Self::Timestamp(us) => Ok(Self::Timestamp(*us)), Self::Int64(s) => Ok(Self::Timestamp(s.saturating_mul(1_000_000))),
            Self::Date(d) => Ok(Self::Timestamp((*d as i64).checked_mul(86_400_000_000).ok_or_else(|| DbError::DataOutOfRange(format!("DATE {d} out of TIMESTAMP range")))?)), Self::String(s) => parse_timestamp_str(s).map(Self::Timestamp),
            _ => Err(te()), }, DataType::Json => match self {
            Self::Jsonb(j) => Ok(Self::Jsonb(j.clone())), Self::String(s) => Ok(Self::Jsonb(Jsonb::from_json_str(s)?)),
            Self::Bool(b) => Ok(Self::Jsonb(Jsonb::from_serde_value(&serde_json::Value::Bool(*b)))),
            Self::Int64(i) => Ok(Self::Jsonb(Jsonb::from_serde_value(&serde_json::Value::from(*i)))),
            Self::Float64(f) => serde_json::Number::from_f64(*f).map(|n| Self::Jsonb(Jsonb::from_serde_value(&serde_json::Value::Number(n)))).ok_or_else(|| DbError::InvalidJson("NaN/Inf not valid JSON".into())),
            Self::Decimal(d) => Ok(Self::Jsonb(Jsonb::from_json_str(&d.to_string())?)),
            _ => Err(DbError::InvalidJson(format!("cannot cast {self:?} to JSON"))), }, } }
    pub fn from_json_param(val: &serde_json::Value) -> Self { match val {
            serde_json::Value::Null => Self::Null, serde_json::Value::Bool(b) => Self::Bool(*b),
            serde_json::Value::Number(n) => n.as_i64().map(Self::Int64)
            .or_else(|| n.as_u64().map(Self::UInt64))
            .unwrap_or_else(|| Self::Float64(n.as_f64().unwrap_or(0.0))), serde_json::Value::String(s) => Self::String(s.clone()),
            serde_json::Value::Object(m) if m.len() == 1 => {
                if let Some(serde_json::Value::String(hx)) = m.get("$smdb_hex") && let Ok(raw) = hex::decode(hx) { return Self::Bytes(Bytes::from(raw)); }
                if let Some(serde_json::Value::String(s)) = m.get("$smdb_i64") && let Ok(i) = s.trim().parse::<i64>() { return Self::Int64(i); }
                if let Some(serde_json::Value::String(s)) = m.get("$smdb_decimal")
                    && let Ok(d) = s.trim().parse::<bigdecimal::BigDecimal>()
                    && d.fractional_digit_count().unsigned_abs() <= 65 && d.digits() <= 65
                { return Self::exact_decimal(d); }
                if let Some(serde_json::Value::String(s)) = m.get("$smdb_date")
                    && let Ok(nd) = NaiveDate::parse_from_str(s.trim(), "%Y-%m-%d")
                {
                    let ep = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
                    return Self::Date((nd - ep).num_days() as i32);
                }
                if let Some(serde_json::Value::String(s)) = m.get("$smdb_timestamp") && let Ok(us) = parse_timestamp_str(s) { return Self::Timestamp(us); }
                Self::Jsonb(Jsonb::from_serde_value(val))
            }
            serde_json::Value::Array(_) | serde_json::Value::Object(_) => Self::Jsonb(Jsonb::from_serde_value(val)), } }
    pub fn to_http_json(&self) -> serde_json::Value { serde_json::to_value(self).unwrap_or(serde_json::Value::Null) }
    #[inline] fn canonical_parts(&self) -> CanonicalDatum<'_> { match self {
            Self::WideDecimal(d) => CanonicalDatum::Wide(d), Self::Enum(_,s) => CanonicalDatum::Str(s), Self::UInt64(u) => CanonicalDatum::Num(CanonicalNum::from_decimal(Decimal::from(*u))), Self::Null => CanonicalDatum::Null, Self::Bool(b) => CanonicalDatum::Bool(*b),
            Self::Int64(i) => CanonicalDatum::Num(CanonicalNum::from_i64(*i)), Self::Float64(f) => CanonicalDatum::Num(CanonicalNum::from_f64(*f)),
            Self::Decimal(d) => CanonicalDatum::Num(CanonicalNum::from_decimal(*d)), Self::String(s) => CanonicalDatum::Str(s),
            Self::Bytes(b) => CanonicalDatum::Bytes(b), Self::Date(d) => CanonicalDatum::Date(*d), Self::Timestamp(t) => CanonicalDatum::Timestamp(*t),
            Self::Jsonb(j) => { let r = j.as_ref(); match r.tag() {
            0 => CanonicalDatum::JsonNull, 1 => CanonicalDatum::Bool(false), 2 => CanonicalDatum::Bool(true),
            3..=5 => CanonicalDatum::Num(r.as_canonical_num().unwrap_or(CanonicalNum::Nan)),
            6 => CanonicalDatum::Str(r.as_str().unwrap_or("")), _ => CanonicalDatum::JsonRaw(SemanticJsonbRef(r)), } } } }
    #[inline] pub fn cmp_total(&self, o: &Self) -> Ordering { match (self, o) {
            (Self::WideDecimal(a), Self::WideDecimal(b)) => a.cmp(b),
            (Self::WideDecimal(a), b) if matches!(b.canonical_parts(), CanonicalDatum::Num(_)) => {
                if let Some(rhs) = b.as_big_decimal() { return a.cmp(&rhs); }
                if let Self::Jsonb(j) = b { return self.cmp_total(&j.as_ref().to_datum()); }
                if b.as_f64() == Some(f64::NEG_INFINITY) { Ordering::Greater } else { Ordering::Less }
            }
            (a, Self::WideDecimal(_)) if matches!(a.canonical_parts(), CanonicalDatum::Num(_)) => o.cmp_total(self).reverse(),
            (Self::Int64(a), Self::Int64(b)) => a.cmp(b), (Self::String(a), Self::String(b)) => a.cmp(b),
            (Self::Float64(a), Self::Float64(b)) if !a.is_nan() && !b.is_nan() => if *a == 0.0 && *b == 0.0 { Ordering::Equal } else { a.partial_cmp(b).unwrap() },
            (Self::Decimal(a), Self::Decimal(b)) => a.cmp(b), (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Date(a), Self::Date(b)) => a.cmp(b), (Self::Timestamp(a), Self::Timestamp(b)) => a.cmp(b),
            (Self::Bytes(a), Self::Bytes(b)) => a.cmp(b), (Self::Null, Self::Null) => Ordering::Equal,
            _ => self.canonical_parts().cmp(&o.canonical_parts()), } }
    #[inline] pub fn cmp_sql(&self, o: &Self) -> Ordering {
        use Datum::*;
        match (self, o) {
            (Bool(b), Int64(_) | UInt64(_) | Float64(_) | Decimal(_) | WideDecimal(_)) =>
                Int64(i64::from(*b)).cmp_total(o),
            (Int64(_) | UInt64(_) | Float64(_) | Decimal(_) | WideDecimal(_), Bool(b)) =>
                self.cmp_total(&Int64(i64::from(*b))),
            _ => self.cmp_total(o),
        }
    }
}
#[derive(PartialEq, Eq, PartialOrd, Ord, Hash)]
enum CanonicalDatum<'a> { Null, JsonNull, Bool(bool), Num(CanonicalNum), Wide(&'a bigdecimal::BigDecimal), Str(&'a str), Bytes(&'a [u8]), Date(i32), Timestamp(i64), JsonRaw(SemanticJsonbRef<'a>) }
impl PartialEq for Datum { #[inline] fn eq(&self, o: &Self) -> bool { self.cmp_total(o) == Ordering::Equal } }
impl Eq for Datum {}
impl PartialOrd for Datum { #[inline] fn partial_cmp(&self, o: &Self) -> Option<Ordering> { Some(self.cmp(o)) } }
impl Ord for Datum { #[inline] fn cmp(&self, o: &Self) -> Ordering { self.cmp_total(o) } }
impl Hash for Datum { #[inline] fn hash<H: Hasher>(&self, s: &mut H) { if let Self::WideDecimal(d) = self {
            if let Ok(narrow) = Decimal::from_str_exact(&d.normalized().to_plain_string()) {
                return Self::Decimal(narrow).hash(s);
            }
            if let Some(f) = d.to_f64() && bigdecimal::BigDecimal::try_from(f).ok().as_ref() == Some(d) {
                return Self::Float64(f).hash(s);
            }
        }
        self.canonical_parts().hash(s); } }
impl Serialize for Datum { fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> { match self {
            Self::WideDecimal(d) => s.serialize_str(&d.to_plain_string()), Self::UInt64(u) => s.serialize_u64(*u), Self::Enum(_,v) => s.serialize_str(v), Self::Null => s.serialize_none(), Self::Bool(b) => s.serialize_bool(*b), Self::Int64(i) => s.serialize_i64(*i),
            Self::Float64(f) => s.serialize_f64(*f), Self::Decimal(d) => s.serialize_str(&d.to_string()),
            Self::String(v) => s.serialize_str(v), Self::Bytes(b) => s.serialize_str(&hex::encode(b)),
            Self::Date(_) | Self::Timestamp(_) => s.serialize_str(&self.to_string_lossy().unwrap_or_default()), Self::Jsonb(j) => j.serialize(s),
            } } }
impl<'de> Deserialize<'de> for Datum { fn deserialize<D: serde::Deserializer<'de>>(d: D) -> Result<Self, D::Error> { Ok(Self::from_json_param(&serde_json::Value::deserialize(d)?)) } }
pub fn parse_timestamp_str(s: &str) -> DbResult<i64> { let t = s.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(t) { return Ok(dt.timestamp_micros()); }
    for fmt in ["%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d %H:%M:%S", "%Y-%m-%dT%H:%M:%S%.f", "%Y-%m-%dT%H:%M:%S"] {
        if let Ok(ndt) = NaiveDateTime::parse_from_str(t, fmt) { return Ok(ndt.and_utc().timestamp_micros()); } }
    if let Ok(nd) = NaiveDate::parse_from_str(t, "%Y-%m-%d") { return Ok(nd.and_hms_opt(0, 0, 0).unwrap().and_utc().timestamp_micros()); }
    Err(DbError::TypeError(format!("invalid TIMESTAMP '{s}'"))) }
#[derive(Debug, Clone, Serialize, Deserialize)] pub struct ColumnMeta { pub name: String, #[serde(rename = "type")] pub data_type: String }
