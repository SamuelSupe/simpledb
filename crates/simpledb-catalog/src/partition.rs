//! Distributed table partitioning specification, deterministic routing, pruning, and online split/DDL.
use crate::TableSchema;
use bytes::BytesMut;
use serde::{Deserialize, Serialize};
use simpledb_common::codec::{
    decode_datum_memcomparable, encode_datum_memcomparable, partition_hash_fmix64,
};
use simpledb_common::{Datum, DbError, DbResult};
use std::cmp::Ordering;
use std::collections::BTreeSet;
use std::ops::Bound;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum HashAlgo {
    #[default]
    ConsistentFmix,
    ModInt,
}

/// Maximum number of partitions per table (matches MySQL 8.0 limit).
pub const MAX_PARTITIONS: usize = 8192;
/// Maximum total number of values across all LIST partitions on a table.
pub const MAX_LIST_VALUES_TOTAL: usize = 65_536;
const MAX_RANGE_EXPR_TOKENS: usize = 64;
const MAX_RANGE_EXPR_DEPTH: usize = 16;

/// Partitioning expressions supported over a single column for `PARTITION BY RANGE (expr)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum RangeExpr {
    /// `YEAR(col)` -> integer calendar year (e.g. `2024`).
    Year,
    /// `MONTH(col)` -> integer calendar month (`1..=12`).
    Month,
    /// `TO_DAYS(col)` -> MySQL day number since year 0 (`1970-01-01` => `719528`).
    ToDays,
    /// `TO_SECONDS(col)` -> MySQL seconds since year 0 (`1970-01-01 00:00:00` => `62167219200`).
    ToSeconds,
    /// `UNIX_TIMESTAMP(col)` -> integer seconds since `1970-01-01 00:00:00 UTC`.
    UnixTimestamp,
}

const MYSQL_TO_DAYS_UNIX_EPOCH: i64 = 719_528;
const MYSQL_TO_SECONDS_UNIX_EPOCH: i64 = MYSQL_TO_DAYS_UNIX_EPOCH * 86_400;

fn civil_from_unix_days(z: i64) -> (i64, u32, u32) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = (yoe as i64) + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y, m as u32, d as u32)
}

#[derive(Debug, PartialEq, Eq)]
enum ExprTok {
    Ident(String),
    LParen,
    RParen,
    Comma,
}

#[derive(Debug)]
enum ExprAst {
    Ident(String),
    Nested(Box<ExprAst>),
    Call { name: String, args: Vec<ExprAst> },
}

fn tokenize_range_expr(input: &str) -> Option<Vec<ExprTok>> {
    let bytes = input.as_bytes();
    let mut i = 0usize;
    let mut tokens = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Block comment `/* ... */` (including MySQL conditional comments skipped as whitespace/unwrapped?
        // Standard SQL block comments between tokens are skipped; unclosed comment fails).
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i += 2;
            let mut closed = false;
            while i + 1 < bytes.len() {
                if bytes[i] == b'*' && bytes[i + 1] == b'/' {
                    i += 2;
                    closed = true;
                    break;
                }
                i += 1;
            }
            if !closed {
                return None;
            }
            continue;
        }
        // Line comments: `-- ...` or `# ...`
        if (b == b'-' && bytes.get(i + 1) == Some(&b'-')) || b == b'#' {
            i += if b == b'#' { 1 } else { 2 };
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        match b {
            b'(' => {
                if tokens.len() >= MAX_RANGE_EXPR_TOKENS {
                    return None;
                }
                tokens.push(ExprTok::LParen);
                i += 1;
            }
            b')' => {
                if tokens.len() >= MAX_RANGE_EXPR_TOKENS {
                    return None;
                }
                tokens.push(ExprTok::RParen);
                i += 1;
            }
            b',' => {
                if tokens.len() >= MAX_RANGE_EXPR_TOKENS {
                    return None;
                }
                tokens.push(ExprTok::Comma);
                i += 1;
            }
            b'`' | b'"' => {
                if tokens.len() >= MAX_RANGE_EXPR_TOKENS {
                    return None;
                }
                // Quoted identifier: MySQL backtick `` `...` `` or ANSI_QUOTES `"..."`.
                let quote = b;
                i += 1;
                let mut ident = String::new();
                let mut closed = false;
                while i < bytes.len() {
                    if bytes[i] == quote {
                        if bytes.get(i + 1) == Some(&quote) {
                            ident.push(quote as char);
                            i += 2;
                        } else {
                            i += 1;
                            closed = true;
                            break;
                        }
                    } else {
                        let ch = input[i..].chars().next()?;
                        ident.push(ch);
                        i += ch.len_utf8();
                    }
                }
                if !closed || ident.is_empty() {
                    return None;
                }
                tokens.push(ExprTok::Ident(ident));
            }
            _ if b.is_ascii_alphabetic() || b == b'_' || b == b'$' => {
                if tokens.len() >= MAX_RANGE_EXPR_TOKENS {
                    return None;
                }
                let start = i;
                i += 1;
                while i < bytes.len()
                    && (bytes[i].is_ascii_alphanumeric() || bytes[i] == b'_' || bytes[i] == b'$')
                {
                    i += 1;
                }
                tokens.push(ExprTok::Ident(input[start..i].to_owned()));
            }
            _ => return None,
        }
    }
    Some(tokens)
}

fn parse_range_expr_ast(tokens: &[ExprTok], pos: &mut usize, depth: usize) -> Option<ExprAst> {
    if depth >= MAX_RANGE_EXPR_DEPTH {
        return None;
    }
    match tokens.get(*pos)? {
        ExprTok::LParen => {
            *pos += 1;
            let inner = parse_range_expr_ast(tokens, pos, depth + 1)?;
            if tokens.get(*pos) != Some(&ExprTok::RParen) {
                return None;
            }
            *pos += 1;
            Some(ExprAst::Nested(Box::new(inner)))
        }
        ExprTok::Ident(name) => {
            let name = name.clone();
            *pos += 1;
            if tokens.get(*pos) == Some(&ExprTok::LParen) {
                *pos += 1;
                let mut args = Vec::new();
                if tokens.get(*pos) != Some(&ExprTok::RParen) {
                    loop {
                        args.push(parse_range_expr_ast(tokens, pos, depth + 1)?);
                        match tokens.get(*pos) {
                            Some(ExprTok::Comma) => *pos += 1,
                            Some(ExprTok::RParen) => break,
                            _ => return None,
                        }
                    }
                }
                if tokens.get(*pos) != Some(&ExprTok::RParen) {
                    return None;
                }
                *pos += 1;
                Some(ExprAst::Call { name, args })
            } else {
                Some(ExprAst::Ident(name))
            }
        }
        _ => None,
    }
}

fn unwrap_nested(mut node: &ExprAst) -> &ExprAst {
    while let ExprAst::Nested(inner) = node {
        node = inner;
    }
    node
}

fn extract_year_from_datum(v: &Datum) -> Option<i64> {
    match v {
        Datum::Date(days) => Some(civil_from_unix_days(i64::from(*days)).0),
        Datum::Timestamp(micros) => {
            let days = micros.div_euclid(1_000_000).div_euclid(86_400);
            Some(civil_from_unix_days(days).0)
        }
        Datum::String(s) => {
            if let Ok(days) = simpledb_common::types::parse_date_str(s) {
                Some(civil_from_unix_days(i64::from(days)).0)
            } else if let Ok(micros) = simpledb_common::types::parse_timestamp_str(s) {
                let days = micros.div_euclid(1_000_000).div_euclid(86_400);
                Some(civil_from_unix_days(days).0)
            } else {
                None
            }
        }
        _ => None,
    }
}

impl RangeExpr {
    pub fn from_name(name: &str) -> Option<Self> {
        match name.trim().to_ascii_uppercase().as_str() {
            "YEAR" => Some(Self::Year),
            "MONTH" => Some(Self::Month),
            "TO_DAYS" => Some(Self::ToDays),
            "TO_SECONDS" => Some(Self::ToSeconds),
            "UNIX_TIMESTAMP" => Some(Self::UnixTimestamp),
            _ => None,
        }
    }
    pub fn sql_name(self) -> &'static str {
        match self {
            Self::Year => "YEAR",
            Self::Month => "MONTH",
            Self::ToDays => "TO_DAYS",
            Self::ToSeconds => "TO_SECONDS",
            Self::UnixTimestamp => "UNIX_TIMESTAMP",
        }
    }
    /// True iff `f(x)` is monotonically non-decreasing across the full column domain
    /// (so raw range predicates `[lo, hi]` map directly to `[f(lo), f(hi)]`).
    #[inline]
    pub fn is_monotonic(self) -> bool {
        !matches!(self, Self::Month)
    }
    pub fn sql_expr(self, col: &str) -> String {
        format!("{}(`{}`)", self.sql_name(), col.replace('`', "``"))
    }
    /// Parse a range-partitioning function expression such as `YEAR(created_at)`,
    /// `(YEAR(created_at))`, ``YEAR(`a(b)`)``, `YEAR("created_at")`, `MONTH(dt)`,
    /// `TO_DAYS(\`dt\`)`, `TO_SECONDS(ts)`, or `UNIX_TIMESTAMP(ts)` via SQL tokenization
    /// and AST parsing into `(RangeExpr, column_name)`.
    pub fn parse_column_expr(expr: &str) -> Option<(Self, String)> {
        let tokens = tokenize_range_expr(expr)?;
        if tokens.is_empty() {
            return None;
        }
        let mut pos = 0usize;
        let ast = parse_range_expr_ast(&tokens, &mut pos, 0)?;
        if pos != tokens.len() {
            return None;
        }
        let ExprAst::Call { name, args } = unwrap_nested(&ast) else {
            return None;
        };
        if args.len() != 1 {
            return None;
        }
        let kind = Self::from_name(name)?;
        let ExprAst::Ident(col) = unwrap_nested(&args[0]) else {
            return None;
        };
        (!col.is_empty()).then(|| (kind, col.clone()))
    }
    pub fn eval(self, v: &Datum) -> DbResult<Datum> {
        match v {
            Datum::Null => Ok(Datum::Null),
            Datum::Date(days) => {
                let d = i64::from(*days);
                let (year, month, _) = civil_from_unix_days(d);
                Ok(Datum::Int64(match self {
                    Self::Year => year,
                    Self::Month => i64::from(month),
                    Self::ToDays => d + MYSQL_TO_DAYS_UNIX_EPOCH,
                    Self::ToSeconds => (d + MYSQL_TO_DAYS_UNIX_EPOCH) * 86_400,
                    Self::UnixTimestamp => d * 86_400,
                }))
            }
            Datum::Timestamp(micros) => {
                let secs = micros.div_euclid(1_000_000);
                let days = secs.div_euclid(86_400);
                let (year, month, _) = civil_from_unix_days(days);
                Ok(Datum::Int64(match self {
                    Self::Year => year,
                    Self::Month => i64::from(month),
                    Self::ToDays => days + MYSQL_TO_DAYS_UNIX_EPOCH,
                    Self::ToSeconds => secs + MYSQL_TO_SECONDS_UNIX_EPOCH,
                    Self::UnixTimestamp => secs,
                }))
            }
            Datum::String(s) => {
                if let Ok(days) = simpledb_common::types::parse_date_str(s) {
                    return self.eval(&Datum::Date(days));
                }
                if let Ok(micros) = simpledb_common::types::parse_timestamp_str(s) {
                    return self.eval(&Datum::Timestamp(micros));
                }
                Err(sem(format!(
                    "cannot evaluate {} on non-temporal string '{s}'",
                    self.sql_name()
                )))
            }
            Datum::Int64(n) if self == Self::Year => {
                if *n == 0 || (1901..=2155).contains(n) {
                    Ok(Datum::Int64(*n))
                } else {
                    Err(sem(format!(
                        "YEAR value {n} out of range (expected 0 or 1901..=2155)"
                    )))
                }
            }
            Datum::UInt64(n) if self == Self::Year => {
                if *n == 0 || (1901..=2155).contains(n) {
                    Ok(Datum::Int64(*n as i64))
                } else {
                    Err(sem(format!(
                        "YEAR value {n} out of range (expected 0 or 1901..=2155)"
                    )))
                }
            }
            other => Err(sem(format!(
                "cannot evaluate {} on datum {other:?}",
                self.sql_name()
            ))),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum PartitionStrategy {
    Hash {
        columns: Vec<String>,
        algo: HashAlgo,
        num_partitions: u32,
    },
    Key {
        columns: Vec<String>,
        num_partitions: u32,
    },
    Range {
        column: String,
        ranges: Vec<RangePartitionDef>,
    },
    RangeExpr {
        column: String,
        expr: RangeExpr,
        ranges: Vec<RangePartitionDef>,
    },
    RangeColumns {
        columns: Vec<String>,
        ranges: Vec<RangeColumnsPartitionDef>,
    },
    List {
        columns: Vec<String>,
        #[serde(default)]
        is_columns: bool,
        lists: Vec<ListPartitionDef>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum PartitionState {
    #[default]
    Active,
    Splitting,
    CatchingUp,
    Retired,
}

macro_rules! p_dto {
    ($($n:ident { $($(#[$a:meta])* $f:ident: $t:ty),* $(,)? };)*) => {
        $(
            #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
            pub struct $n { $( $(#[$a])* pub $f: $t, )* }
        )*
    };
}

p_dto! {
    RangePartitionDef { partition_id: u32, name: String, upper_bound: Option<Datum> };
    RangeColumnsPartitionDef { partition_id: u32, name: String, upper_bounds: Vec<Option<Datum>> };
    ListPartitionDef { partition_id: u32, name: String, values: Vec<Vec<Datum>>, #[serde(default)] is_default: bool };
    PartitionPlacement { partition_id: u32, name: String, cell_id: String, #[serde(default)] state: PartitionState };
    PartitionSpec { strategy: PartitionStrategy, placements: Vec<PartitionPlacement>, epoch: u64, #[serde(default)] storage_id: u32, #[serde(default)] previous_storage_id: u32, #[serde(default)] readable_since: u64 };
}

/// Structured partition metadata row for `INFORMATION_SCHEMA.PARTITIONS`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionInfoRow {
    pub partition_name: String,
    pub partition_ordinal_position: u32,
    pub partition_method: String,
    pub partition_expression: String,
    pub partition_description: Option<String>,
    pub partition_id: u32,
    pub cell_id: String,
    pub state: PartitionState,
    pub epoch: u64,
    #[serde(default)]
    pub table_rows: Option<u64>,
    #[serde(default)]
    pub data_length: Option<u64>,
}

#[inline]
pub fn cmp_partition_datum(a: &Datum, b: &Datum) -> Ordering {
    match (a, b) {
        (Datum::Enum(oa, _), Datum::Enum(ob, _)) => oa.cmp(ob),
        _ => simpledb_common::types::cmp_temporal_pair(a, b).unwrap_or_else(|| a.cmp_total(b)),
    }
}

fn cmp_opt_bound(a: &Option<Datum>, b: &Option<Datum>) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Greater, // MAXVALUE > any concrete value
        (Some(_), None) => Ordering::Less,
        (Some(x), Some(y)) => cmp_partition_datum(x, y),
    }
}

fn cmp_bound_tuples(a: &[Option<Datum>], b: &[Option<Datum>]) -> Ordering {
    for (x, y) in a.iter().zip(b.iter()) {
        let ord = cmp_opt_bound(x, y);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    a.len().cmp(&b.len())
}

fn cmp_val_tuple_vs_upper(vals: &[Datum], upper: &[Option<Datum>]) -> Ordering {
    for (v, u) in vals.iter().zip(upper.iter()) {
        let ord = match u {
            None => Ordering::Less, // every concrete datum (including NULL) < MAXVALUE
            Some(ub) => cmp_partition_datum(v, ub),
        };
        if ord != Ordering::Equal {
            return ord;
        }
    }
    vals.len().cmp(&upper.len())
}

fn datum_tuple_eq(a: &[Datum], b: &[Datum]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b.iter())
            .all(|(x, y)| cmp_partition_datum(x, y).is_eq())
}

fn sem(m: impl Into<String>) -> DbError {
    DbError::SemanticError(m.into())
}

fn build_uniform(cols: &[String], n: u32, cells: &[String]) -> DbResult<Vec<PartitionPlacement>> {
    let mut seen = BTreeSet::new();
    if cols.is_empty()
        || cols.iter().any(|c| !seen.insert(c.to_ascii_lowercase()))
        || n == 0
        || (n as usize) > MAX_PARTITIONS
        || cells.is_empty()
    {
        return Err(sem("invalid partition columns, count, or cells"));
    }
    Ok((0..n)
        .map(|i| PartitionPlacement {
            partition_id: i,
            name: format!("p{i}"),
            cell_id: cells[(i as usize) % cells.len()].clone(),
            state: PartitionState::Active,
        })
        .collect())
}

fn validate_range_order(ranges: &[RangePartitionDef]) -> DbResult<()> {
    if ranges.is_empty() {
        return Err(sem("invalid RANGE partition count"));
    }
    let (mut saw_max, mut prev) = (false, None::<&Datum>);
    for r in ranges {
        if saw_max {
            return Err(sem(format!("invalid/dup RANGE '{}'", r.name)));
        }
        match &r.upper_bound {
            Some(b) if b.is_null() || prev.is_some_and(|p| cmp_partition_datum(b, p).is_le()) => {
                return Err(sem(format!("bad RANGE bound on '{}'", r.name)));
            }
            Some(b) => prev = Some(b),
            None => saw_max = true,
        }
    }
    Ok(())
}

fn validate_range_columns_order(arity: usize, ranges: &[RangeColumnsPartitionDef]) -> DbResult<()> {
    if arity == 0 || ranges.is_empty() {
        return Err(sem("invalid RANGE COLUMNS partition count or columns"));
    }
    let mut prev: Option<&[Option<Datum>]> = None;
    for r in ranges {
        if r.upper_bounds.len() != arity {
            return Err(sem(format!(
                "RANGE COLUMNS partition '{}' bound arity {} != {arity}",
                r.name,
                r.upper_bounds.len()
            )));
        }
        if r.upper_bounds
            .iter()
            .any(|b| b.as_ref().is_some_and(Datum::is_null))
        {
            return Err(sem(format!("NULL not allowed in RANGE COLUMNS bound '{}'", r.name)));
        }
        if let Some(p) = prev
            && cmp_bound_tuples(&r.upper_bounds, p).is_le()
        {
            return Err(sem(format!("bad RANGE COLUMNS bound order on '{}'", r.name)));
        }
        prev = Some(&r.upper_bounds);
    }
    Ok(())
}

fn encode_list_tuple_key(tup: &[Datum], buf: &mut BytesMut) -> Vec<u8> {
    buf.clear();
    for d in tup {
        match d {
            Datum::Enum(rank, _) => {
                encode_datum_memcomparable(&Datum::Enum(*rank, String::new()), buf);
            }
            Datum::UInt64(u) if *u <= i64::MAX as u64 => {
                encode_datum_memcomparable(&Datum::Int64(*u as i64), buf);
            }
            Datum::Date(days) => {
                let micros = i64::from(*days).saturating_mul(86_400_000_000);
                encode_datum_memcomparable(&Datum::Timestamp(micros), buf);
            }
            other => encode_datum_memcomparable(other, buf),
        }
    }
    buf.to_vec()
}

fn validate_list_defs(arity: usize, lists: &[ListPartitionDef]) -> DbResult<()> {
    if arity == 0 || lists.is_empty() || lists.len() > MAX_PARTITIONS {
        return Err(sem("invalid LIST partition count or columns"));
    }
    let mut seen_names = BTreeSet::new();
    let mut seen_tuples: BTreeSet<Vec<u8>> = BTreeSet::new();
    let mut enc_buf = BytesMut::with_capacity(arity * 16);
    let mut total_values = 0usize;
    let mut default_count = 0usize;
    for l in lists {
        if l.name.trim().is_empty() || !seen_names.insert(l.name.to_ascii_lowercase()) {
            return Err(sem(format!("invalid/dup LIST '{}'", l.name)));
        }
        if l.is_default {
            default_count += 1;
            if default_count > 1 {
                return Err(sem("at most one DEFAULT LIST partition is allowed"));
            }
        } else if l.values.is_empty() {
            return Err(sem(format!("LIST partition '{}' must specify at least one value", l.name)));
        }
        total_values = total_values.saturating_add(l.values.len());
        if total_values > MAX_LIST_VALUES_TOTAL {
            return Err(sem(format!(
                "maximum LIST partition values ({MAX_LIST_VALUES_TOTAL}) exceeded"
            )));
        }
        for tup in &l.values {
            if tup.len() != arity {
                return Err(sem(format!(
                    "LIST partition '{}' value arity {} != {arity}",
                    l.name,
                    tup.len()
                )));
            }
            let key = encode_list_tuple_key(tup, &mut enc_buf);
            if !seen_tuples.insert(key) {
                return Err(sem(format!(
                    "duplicate value {:?} in LIST partition '{}'",
                    tup, l.name
                )));
            }
        }
    }
    Ok(())
}

fn hash_datums(vals: &[Datum], n: u32) -> DbResult<u32> {
    if n == 0 {
        return Err(sem("invalid partition count 0"));
    }
    let mut buf = BytesMut::with_capacity(vals.len() * 16);
    vals.iter().for_each(|v| encode_datum_memcomparable(v, &mut buf));
    Ok((partition_hash_fmix64(&buf) % (n as u64)) as u32)
}

fn esc_ident(s: &str) -> String {
    s.replace('`', "``")
}

fn esc_sql_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\\' => out.push_str("\\\\"),
            '\'' => out.push_str("\\'"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\0' => out.push_str("\\0"),
            _ => out.push(ch),
        }
    }
    out
}

fn fmt_datum_literal(d: &Datum) -> String {
    match d {
        Datum::Null => "NULL".into(),
        Datum::Int64(n) => n.to_string(),
        Datum::UInt64(n) => n.to_string(),
        Datum::Float64(f) => f.to_string(),
        Datum::Decimal(d) => d.to_string(),
        Datum::WideDecimal(d) => d.to_string(),
        Datum::Bool(b) => i32::from(*b).to_string(),
        Datum::String(s) | Datum::Enum(_, s) => format!("'{}'", esc_sql_str(s)),
        Datum::Bytes(b) => {
            let hex: String = b.iter().map(|x| format!("{x:02x}")).collect();
            format!("X'{hex}'")
        }
        other => format!("'{}'", esc_sql_str(&other.to_string_lossy().unwrap_or_default())),
    }
}

fn fmt_opt_bound(ub: &Option<Datum>) -> String {
    match ub {
        Some(d) => fmt_datum_literal(d),
        None => "MAXVALUE".into(),
    }
}

fn fmt_cols_backtick(cs: &[String]) -> String {
    cs.iter()
        .map(|c| format!("`{}`", esc_ident(c)))
        .collect::<Vec<_>>()
        .join(", ")
}

fn prune_single_range_defs(
    ranges: &[RangePartitionDef],
    lower: Bound<&Datum>,
    upper: Bound<&Datum>,
) -> Vec<u32> {
    let (mut out, mut lo_p) = (Vec::new(), None::<&Datum>);
    for r in ranges {
        let below = matches!(
            (&r.upper_bound, lower),
            (Some(ub), Bound::Included(l) | Bound::Excluded(l))
                if cmp_partition_datum(ub, l).is_le()
        );
        let above = matches!((lo_p, upper), (Some(p), Bound::Included(h)) if cmp_partition_datum(p, h).is_gt())
            || matches!((lo_p, upper), (Some(p), Bound::Excluded(h)) if cmp_partition_datum(p, h).is_ge());
        if !below && !above {
            out.push(r.partition_id);
        }
        lo_p = r.upper_bound.as_ref();
    }
    out
}

impl PartitionSpec {
    fn init(strategy: PartitionStrategy, placements: Vec<PartitionPlacement>) -> Self {
        Self {
            strategy,
            placements,
            epoch: 1,
            storage_id: 0,
            previous_storage_id: 0,
            readable_since: 0,
        }
    }

    pub fn new_hash(
        columns: Vec<String>,
        algo: HashAlgo,
        num_partitions: u32,
        cells: &[String],
    ) -> DbResult<Self> {
        let p = build_uniform(&columns, num_partitions, cells)?;
        Ok(Self::init(
            PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions,
            },
            p,
        ))
    }

    pub fn new_key(columns: Vec<String>, num_partitions: u32, cells: &[String]) -> DbResult<Self> {
        let p = build_uniform(&columns, num_partitions, cells)?;
        Ok(Self::init(
            PartitionStrategy::Key {
                columns,
                num_partitions,
            },
            p,
        ))
    }

    pub fn new_range_raw(
        column: String,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        if defs.is_empty() || defs.len() > MAX_PARTITIONS || cells.is_empty() {
            return Err(sem("invalid RANGE partition count or cells"));
        }
        let (mut ranges, mut placements, mut seen, mut saw_max) = (
            Vec::with_capacity(defs.len()),
            Vec::with_capacity(defs.len()),
            BTreeSet::new(),
            false,
        );
        for (i, (name, ub)) in defs.into_iter().enumerate() {
            if name.trim().is_empty() || !seen.insert(name.to_ascii_lowercase()) || saw_max {
                return Err(sem(format!("invalid/dup RANGE '{name}'")));
            }
            match &ub {
                Some(b) if b.is_null() => return Err(sem(format!("bad RANGE bound on '{name}'"))),
                None => saw_max = true,
                _ => {}
            }
            let pid = i as u32;
            placements.push(PartitionPlacement {
                partition_id: pid,
                name: name.clone(),
                cell_id: cells[i % cells.len()].clone(),
                state: PartitionState::Active,
            });
            ranges.push(RangePartitionDef {
                partition_id: pid,
                name,
                upper_bound: ub,
            });
        }
        Ok(Self::init(
            PartitionStrategy::Range { column, ranges },
            placements,
        ))
    }

    pub fn new_range(
        column: String,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        let spec = Self::new_range_raw(column, defs, cells)?;
        if let PartitionStrategy::Range { ref ranges, .. } = spec.strategy {
            validate_range_order(ranges)?;
        }
        Ok(spec)
    }

    pub fn new_range_expr(
        column: String,
        expr: RangeExpr,
        defs: Vec<(String, Option<Datum>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        let base = Self::new_range(column.clone(), defs, cells)?;
        let PartitionStrategy::Range { ranges, .. } = base.strategy else {
            unreachable!()
        };
        Ok(Self::init(
            PartitionStrategy::RangeExpr {
                column,
                expr,
                ranges,
            },
            base.placements,
        ))
    }

    pub fn new_range_columns(
        columns: Vec<String>,
        defs: Vec<(String, Vec<Option<Datum>>)>,
        cells: &[String],
    ) -> DbResult<Self> {
        let mut seen_cols = BTreeSet::new();
        if columns.is_empty()
            || columns.iter().any(|c| !seen_cols.insert(c.to_ascii_lowercase()))
            || defs.is_empty()
            || defs.len() > MAX_PARTITIONS
            || cells.is_empty()
        {
            return Err(sem("invalid RANGE COLUMNS partition definition"));
        }
        let mut ranges = Vec::with_capacity(defs.len());
        let mut placements = Vec::with_capacity(defs.len());
        let mut seen_names = BTreeSet::new();
        for (i, (name, upper_bounds)) in defs.into_iter().enumerate() {
            if name.trim().is_empty() || !seen_names.insert(name.to_ascii_lowercase()) {
                return Err(sem(format!("invalid/dup RANGE COLUMNS '{name}'")));
            }
            let pid = i as u32;
            placements.push(PartitionPlacement {
                partition_id: pid,
                name: name.clone(),
                cell_id: cells[i % cells.len()].clone(),
                state: PartitionState::Active,
            });
            ranges.push(RangeColumnsPartitionDef {
                partition_id: pid,
                name,
                upper_bounds,
            });
        }
        validate_range_columns_order(columns.len(), &ranges)?;
        Ok(Self::init(
            PartitionStrategy::RangeColumns { columns, ranges },
            placements,
        ))
    }

    pub fn new_list(
        columns: Vec<String>,
        is_columns: bool,
        defs: Vec<(String, Vec<Vec<Datum>>, bool)>,
        cells: &[String],
    ) -> DbResult<Self> {
        let mut seen_cols = BTreeSet::new();
        if columns.is_empty()
            || (!is_columns && columns.len() != 1)
            || columns.iter().any(|c| !seen_cols.insert(c.to_ascii_lowercase()))
            || defs.is_empty()
            || defs.len() > MAX_PARTITIONS
            || cells.is_empty()
        {
            return Err(sem("invalid LIST partition definition"));
        }
        let mut lists = Vec::with_capacity(defs.len());
        let mut placements = Vec::with_capacity(defs.len());
        for (i, (name, values, is_default)) in defs.into_iter().enumerate() {
            let pid = i as u32;
            placements.push(PartitionPlacement {
                partition_id: pid,
                name: name.clone(),
                cell_id: cells[i % cells.len()].clone(),
                state: PartitionState::Active,
            });
            lists.push(ListPartitionDef {
                partition_id: pid,
                name,
                values,
                is_default,
            });
        }
        validate_list_defs(columns.len(), &lists)?;
        Ok(Self::init(
            PartitionStrategy::List {
                columns,
                is_columns,
                lists,
            },
            placements,
        ))
    }

    pub fn physical_id(&self, logical: u32) -> u32 {
        if self.storage_id == 0 {
            logical
        } else {
            self.storage_id
        }
    }

    pub fn partition_columns(&self) -> Vec<&str> {
        match &self.strategy {
            PartitionStrategy::Hash { columns, .. }
            | PartitionStrategy::Key { columns, .. }
            | PartitionStrategy::RangeColumns { columns, .. }
            | PartitionStrategy::List { columns, .. } => {
                columns.iter().map(String::as_str).collect()
            }
            PartitionStrategy::Range { column, .. }
            | PartitionStrategy::RangeExpr { column, .. } => vec![column.as_str()],
        }
    }

    pub fn placement_for(&self, pid: u32) -> Option<&PartitionPlacement> {
        self.placements
            .get(pid as usize)
            .filter(|p| p.partition_id == pid)
            .or_else(|| self.placements.iter().find(|p| p.partition_id == pid))
    }

    pub fn find_partition(&self, name: &str) -> Option<&PartitionPlacement> {
        self.placements
            .iter()
            .find(|p| p.name.eq_ignore_ascii_case(name) && p.state != PartitionState::Retired)
    }

    pub fn all_active_placements(&self) -> Vec<&PartitionPlacement> {
        self.placements
            .iter()
            .filter(|p| p.state != PartitionState::Retired)
            .collect()
    }

    /// Active placements in logical partition order (`ranges` order for `RANGE`/`RANGE COLUMNS`,
    /// `lists` order for `LIST`/`LIST COLUMNS`, ascending `partition_id` for `HASH`/`KEY`).
    pub fn ordered_active_placements(&self) -> Vec<&PartitionPlacement> {
        match &self.strategy {
            PartitionStrategy::Range { ranges, .. }
            | PartitionStrategy::RangeExpr { ranges, .. } => ranges
                .iter()
                .filter_map(|r| {
                    self.placement_for(r.partition_id)
                        .filter(|p| p.state != PartitionState::Retired)
                })
                .collect(),
            PartitionStrategy::RangeColumns { ranges, .. } => ranges
                .iter()
                .filter_map(|r| {
                    self.placement_for(r.partition_id)
                        .filter(|p| p.state != PartitionState::Retired)
                })
                .collect(),
            PartitionStrategy::List { lists, .. } => lists
                .iter()
                .filter_map(|l| {
                    self.placement_for(l.partition_id)
                        .filter(|p| p.state != PartitionState::Retired)
                })
                .collect(),
            PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => {
                let mut pls = self.all_active_placements();
                pls.sort_by_key(|p| p.partition_id);
                pls
            }
        }
    }

    pub fn distinct_cell_ids(&self) -> Vec<String> {
        self.all_active_placements()
            .into_iter()
            .map(|p| p.cell_id.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    pub fn prune_in_set(&self, tuples: &[Vec<Datum>]) -> DbResult<Vec<u32>> {
        Ok(tuples
            .iter()
            .map(|t| self.route_values(t))
            .collect::<DbResult<BTreeSet<_>>>()?
            .into_iter()
            .collect())
    }

    pub fn validate_against_schema(&self, schema: &TableSchema) -> DbResult<()> {
        if !schema.foreign_keys.is_empty() {
            return Err(DbError::Unsupported(
                "FOREIGN KEY not supported on partitioned tables".into(),
            ));
        }
        if let Some(bad) = schema.indexes.iter().find(|i| {
            !matches!(i.kind, crate::IndexKind::BTree)
                && !(!i.is_global && matches!(i.kind, crate::IndexKind::Inverted(_)))
        }) {
            return Err(DbError::Unsupported(format!(
                "index '{}' kind is not supported on partitioned tables",
                bad.name
            )));
        }
        if schema.has_implicit_rowid {
            return Err(sem("partitioned table requires explicit PRIMARY KEY"));
        }
        let (pcols, pk) = (self.partition_columns(), schema.pk_col_indices());
        if pcols.is_empty() {
            return Err(sem("partition specification requires at least one column"));
        }
        let mut seen_cols = BTreeSet::new();
        for pc in &pcols {
            if !seen_cols.insert(pc.to_ascii_lowercase()) {
                return Err(sem(format!("duplicate partition column '{pc}'")));
            }
            let ci = schema
                .column_index(pc)
                .ok_or_else(|| DbError::ColumnNotFound((*pc).into()))?;
            if !pk.contains(&ci) {
                return Err(sem(format!("PRIMARY KEY must include '{pc}'")));
            }
        }
        for idx in schema.indexes.iter().filter(|i| i.is_unique && !i.is_global) {
            if let Some(m) = pcols
                .iter()
                .find(|pc| !idx.columns.iter().any(|c| c.eq_ignore_ascii_case(pc)))
            {
                return Err(sem(format!(
                    "local UNIQUE '{}' must include '{m}'",
                    idx.name
                )));
            }
        }
        if self.placements.is_empty() {
            return Err(sem("partition specification requires at least one placement"));
        }
        let mut seen_pids = BTreeSet::new();
        for pl in &self.placements {
            if !seen_pids.insert(pl.partition_id) {
                return Err(sem(format!(
                    "duplicate placement for partition {}",
                    pl.partition_id
                )));
            }
            if pl.cell_id.trim().is_empty() {
                return Err(sem(format!(
                    "empty cell_id for partition {}",
                    pl.partition_id
                )));
            }
        }
        match &self.strategy {
            PartitionStrategy::Hash {
                num_partitions: n, ..
            }
            | PartitionStrategy::Key {
                num_partitions: n, ..
            } => {
                if *n == 0 || (*n as usize) > MAX_PARTITIONS {
                    return Err(sem("invalid partition count"));
                }
                for pid in 0..*n {
                    if !self
                        .placement_for(pid)
                        .is_some_and(|p| p.state != PartitionState::Retired)
                    {
                        return Err(sem(format!(
                            "missing active placement for partition {pid}"
                        )));
                    }
                }
            }
            PartitionStrategy::Range { ranges, .. }
            | PartitionStrategy::RangeExpr { ranges, .. } => {
                if ranges.len() > MAX_PARTITIONS {
                    return Err(sem("invalid RANGE partition count"));
                }
                validate_range_order(ranges)?;
                let mut seen_names = BTreeSet::new();
                for r in ranges {
                    if r.name.trim().is_empty() || !seen_names.insert(r.name.to_ascii_lowercase()) {
                        return Err(sem(format!("invalid/dup RANGE '{}'", r.name)));
                    }
                    if !self
                        .placement_for(r.partition_id)
                        .is_some_and(|p| p.state != PartitionState::Retired)
                    {
                        return Err(sem(format!(
                            "missing active placement for RANGE partition '{}'",
                            r.name
                        )));
                    }
                }
            }
            PartitionStrategy::RangeColumns { columns, ranges } => {
                if ranges.len() > MAX_PARTITIONS {
                    return Err(sem("invalid RANGE COLUMNS partition count"));
                }
                validate_range_columns_order(columns.len(), ranges)?;
                let mut seen_names = BTreeSet::new();
                for r in ranges {
                    if r.name.trim().is_empty() || !seen_names.insert(r.name.to_ascii_lowercase()) {
                        return Err(sem(format!("invalid/dup RANGE COLUMNS '{}'", r.name)));
                    }
                    if !self
                        .placement_for(r.partition_id)
                        .is_some_and(|p| p.state != PartitionState::Retired)
                    {
                        return Err(sem(format!(
                            "missing active placement for RANGE COLUMNS partition '{}'",
                            r.name
                        )));
                    }
                }
            }
            PartitionStrategy::List { columns, lists, .. } => {
                validate_list_defs(columns.len(), lists)?;
                for l in lists {
                    if !self
                        .placement_for(l.partition_id)
                        .is_some_and(|p| p.state != PartitionState::Retired)
                    {
                        return Err(sem(format!(
                            "missing active placement for LIST partition '{}'",
                            l.name
                        )));
                    }
                }
            }
        }
        Ok(())
    }

    pub fn is_colocated_with(&self, o: &Self) -> bool {
        self.placements.len() == o.placements.len()
            && self
                .placements
                .iter()
                .zip(&o.placements)
                .all(|(a, b)| a.partition_id == b.partition_id && a.cell_id == b.cell_id)
            && match (&self.strategy, &o.strategy) {
                (
                    PartitionStrategy::Hash {
                        algo: a1,
                        num_partitions: n1,
                        ..
                    },
                    PartitionStrategy::Hash {
                        algo: a2,
                        num_partitions: n2,
                        ..
                    },
                ) => a1 == a2 && n1 == n2,
                (
                    PartitionStrategy::Key {
                        num_partitions: n1, ..
                    },
                    PartitionStrategy::Key {
                        num_partitions: n2, ..
                    },
                ) => n1 == n2,
                (
                    PartitionStrategy::Range { ranges: r1, .. },
                    PartitionStrategy::Range { ranges: r2, .. },
                ) => {
                    r1.len() == r2.len()
                        && r1.iter().zip(r2).all(|(x, y)| {
                            x.partition_id == y.partition_id && x.upper_bound == y.upper_bound
                        })
                }
                (
                    PartitionStrategy::RangeExpr {
                        expr: e1,
                        ranges: r1,
                        ..
                    },
                    PartitionStrategy::RangeExpr {
                        expr: e2,
                        ranges: r2,
                        ..
                    },
                ) => {
                    e1 == e2
                        && r1.len() == r2.len()
                        && r1.iter().zip(r2).all(|(x, y)| {
                            x.partition_id == y.partition_id && x.upper_bound == y.upper_bound
                        })
                }
                (
                    PartitionStrategy::RangeColumns { ranges: r1, .. },
                    PartitionStrategy::RangeColumns { ranges: r2, .. },
                ) => {
                    r1.len() == r2.len()
                        && r1.iter().zip(r2).all(|(x, y)| {
                            x.partition_id == y.partition_id && x.upper_bounds == y.upper_bounds
                        })
                }
                (
                    PartitionStrategy::List { lists: l1, .. },
                    PartitionStrategy::List { lists: l2, .. },
                ) => {
                    l1.len() == l2.len()
                        && l1.iter().zip(l2).all(|(x, y)| {
                            x.partition_id == y.partition_id
                                && x.is_default == y.is_default
                                && x.values == y.values
                        })
                }
                _ => false,
            }
    }

    pub fn route_row(&self, schema: &TableSchema, row: &[Datum]) -> DbResult<u32> {
        let cols = self.partition_columns();
        let val = |pc: &str| -> DbResult<&Datum> {
            let ci = schema
                .column_index(pc)
                .ok_or_else(|| DbError::ColumnNotFound(pc.into()))?;
            Ok(row.get(ci).unwrap_or(&Datum::Null))
        };
        if cols.len() == 1 {
            return self.route_values(std::slice::from_ref(val(cols[0])?));
        }
        let vs: Vec<_> = cols
            .into_iter()
            .map(|pc| val(pc).cloned())
            .collect::<DbResult<_>>()?;
        self.route_values(&vs)
    }

    /// Decode a memcomparable primary-key suffix directly and route it to its partition ID.
    pub fn route_pk_bytes(&self, schema: &TableSchema, mut pk_bytes: &[u8]) -> DbResult<u32> {
        let mut row = vec![Datum::Null; schema.columns.len()];
        for ci in schema.pk_col_indices() {
            let (d, rem) = decode_datum_memcomparable(pk_bytes)?;
            row[ci] = d;
            pk_bytes = rem;
        }
        if !pk_bytes.is_empty() {
            return Err(DbError::Corruption("invalid primary key suffix".into()));
        }
        self.route_row(schema, &row)
    }

    pub fn route_values(&self, vals: &[Datum]) -> DbResult<u32> {
        match &self.strategy {
            PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions: n,
            } => {
                if *n == 0 || vals.len() != columns.len() {
                    return Err(sem("invalid HASH partition count or arity mismatch"));
                }
                if *algo == HashAlgo::ModInt && vals.len() == 1 {
                    match &vals[0] {
                        Datum::UInt64(u) => return Ok((*u % u64::from(*n)) as u32),
                        v => {
                            if let Some(i) = v.as_i64() {
                                return Ok(i.rem_euclid(i64::from(*n)) as u32);
                            }
                        }
                    }
                }
                hash_datums(vals, *n)
            }
            PartitionStrategy::Key {
                columns,
                num_partitions: n,
            } => {
                if *n == 0 || vals.len() != columns.len() {
                    return Err(sem("invalid KEY partition count or arity mismatch"));
                }
                hash_datums(vals, *n)
            }
            PartitionStrategy::Range { ranges, .. } => {
                let first = ranges.first().ok_or_else(|| sem("empty RANGE spec"))?;
                let v = vals.first().ok_or_else(|| sem("missing RANGE value"))?;
                if v.is_null() {
                    return Ok(first.partition_id);
                }
                let i = ranges.partition_point(|r| {
                    r.upper_bound
                        .as_ref()
                        .is_some_and(|u| cmp_partition_datum(u, v).is_le())
                });
                ranges
                    .get(i)
                    .map(|r| r.partition_id)
                    .ok_or_else(|| sem(format!("no RANGE partition covers {v:?}")))
            }
            PartitionStrategy::RangeExpr { expr, ranges, .. } => {
                let first = ranges.first().ok_or_else(|| sem("empty RANGE spec"))?;
                let raw = vals.first().ok_or_else(|| sem("missing RANGE value"))?;
                let v = expr.eval(raw)?;
                if v.is_null() {
                    return Ok(first.partition_id);
                }
                let i = ranges.partition_point(|r| {
                    r.upper_bound
                        .as_ref()
                        .is_some_and(|u| cmp_partition_datum(u, &v).is_le())
                });
                ranges
                    .get(i)
                    .map(|r| r.partition_id)
                    .ok_or_else(|| sem(format!("no RANGE partition covers {v:?}")))
            }
            PartitionStrategy::RangeColumns { columns, ranges } => {
                if vals.len() != columns.len() {
                    return Err(sem(format!(
                        "RANGE COLUMNS arity mismatch: got {}, expected {}",
                        vals.len(),
                        columns.len()
                    )));
                }
                let i = ranges.partition_point(|r| {
                    cmp_val_tuple_vs_upper(vals, &r.upper_bounds).is_ge()
                });
                ranges
                    .get(i)
                    .map(|r| r.partition_id)
                    .ok_or_else(|| sem(format!("no RANGE COLUMNS partition covers {vals:?}")))
            }
            PartitionStrategy::List { columns, lists, .. } => {
                if vals.len() != columns.len() {
                    return Err(sem(format!(
                        "LIST arity mismatch: got {}, expected {}",
                        vals.len(),
                        columns.len()
                    )));
                }
                let mut default_pid = None;
                for l in lists {
                    if l.values.iter().any(|t| datum_tuple_eq(t, vals)) {
                        return Ok(l.partition_id);
                    }
                    if l.is_default {
                        default_pid = Some(l.partition_id);
                    }
                }
                default_pid.ok_or_else(|| sem(format!("no LIST partition covers {vals:?}")))
            }
        }
    }

    pub fn prune_range(&self, lower: Bound<&Datum>, upper: Bound<&Datum>) -> Vec<u32> {
        let empty = match (lower, upper) {
            (Bound::Included(lo), Bound::Included(hi)) => cmp_partition_datum(lo, hi).is_gt(),
            (
                Bound::Included(lo) | Bound::Excluded(lo),
                Bound::Included(hi) | Bound::Excluded(hi),
            ) => cmp_partition_datum(lo, hi).is_ge(),
            _ => false,
        };
        if empty {
            return Vec::new();
        }
        match &self.strategy {
            PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => {
                if let (Bound::Included(lo), Bound::Included(hi)) = (lower, upper)
                    && cmp_partition_datum(lo, hi).is_eq()
                    && let Ok(pid) = self.route_values(std::slice::from_ref(lo))
                {
                    return vec![pid];
                }
                self.all_active_placements()
                    .into_iter()
                    .map(|p| p.partition_id)
                    .collect()
            }
            PartitionStrategy::Range { ranges, .. } => {
                prune_single_range_defs(ranges, lower, upper)
            }
            PartitionStrategy::RangeExpr { expr, ranges, .. } => {
                if !expr.is_monotonic() {
                    // Non-monotonic functions (e.g. `MONTH(col)`) are monotonic ONLY within a
                    // single calendar year; otherwise fall back to all partitions conservatively.
                    let (lo_raw, hi_raw) = match (lower, upper) {
                        (
                            Bound::Included(l) | Bound::Excluded(l),
                            Bound::Included(h) | Bound::Excluded(h),
                        ) => (l, h),
                        _ => return ranges.iter().map(|r| r.partition_id).collect(),
                    };
                    let (Some(ly), Some(hy)) = (
                        extract_year_from_datum(lo_raw),
                        extract_year_from_datum(hi_raw),
                    ) else {
                        return ranges.iter().map(|r| r.partition_id).collect();
                    };
                    if ly != hy {
                        return ranges.iter().map(|r| r.partition_id).collect();
                    }
                }
                let eval_lo = |b: Bound<&Datum>| -> Option<Datum> {
                    match b {
                        Bound::Included(l) => expr.eval(l).ok(),
                        Bound::Excluded(Datum::Date(d)) => d
                            .checked_add(1)
                            .and_then(|next| expr.eval(&Datum::Date(next)).ok()),
                        Bound::Excluded(Datum::Timestamp(us)) => us
                            .checked_add(1)
                            .and_then(|next| expr.eval(&Datum::Timestamp(next)).ok()),
                        Bound::Excluded(l) => expr.eval(l).ok(),
                        Bound::Unbounded => None,
                    }
                };
                let eval_hi = |b: Bound<&Datum>| -> Option<Datum> {
                    match b {
                        Bound::Included(h) => expr.eval(h).ok(),
                        Bound::Excluded(Datum::Date(d)) => d
                            .checked_sub(1)
                            .and_then(|prev| expr.eval(&Datum::Date(prev)).ok()),
                        Bound::Excluded(Datum::Timestamp(us)) => us
                            .checked_sub(1)
                            .and_then(|prev| expr.eval(&Datum::Timestamp(prev)).ok()),
                        Bound::Excluded(h) => expr.eval(h).ok(),
                        Bound::Unbounded => None,
                    }
                };
                let lo_val = eval_lo(lower);
                let hi_val = eval_hi(upper);
                let lo_b = lo_val
                    .as_ref()
                    .filter(|d| !d.is_null())
                    .map_or(Bound::Unbounded, Bound::Included);
                let hi_b = hi_val
                    .as_ref()
                    .filter(|d| !d.is_null())
                    .map_or(Bound::Unbounded, Bound::Included);
                prune_single_range_defs(ranges, lo_b, hi_b)
            }
            PartitionStrategy::RangeColumns { columns, ranges } => {
                let single_col = columns.len() == 1;
                let (mut out, mut prev_first) = (Vec::new(), None::<&Datum>);
                for r in ranges {
                    let cur_first = r.upper_bounds.first().and_then(Option::as_ref);
                    let below = match (cur_first, lower) {
                        (Some(ub), Bound::Included(l)) if single_col => {
                            cmp_partition_datum(ub, l).is_le()
                        }
                        (Some(ub), Bound::Included(l)) => cmp_partition_datum(ub, l).is_lt(),
                        (Some(ub), Bound::Excluded(l)) => cmp_partition_datum(ub, l).is_le(),
                        _ => false,
                    };
                    let above = match (prev_first, upper) {
                        (Some(p), Bound::Included(h)) => cmp_partition_datum(p, h).is_gt(),
                        (Some(p), Bound::Excluded(h)) => cmp_partition_datum(p, h).is_ge(),
                        _ => false,
                    };
                    if !below && !above {
                        out.push(r.partition_id);
                    }
                    prev_first = cur_first;
                }
                out
            }
            PartitionStrategy::List { columns, lists, .. } => {
                if columns.len() != 1 {
                    return self
                        .all_active_placements()
                        .into_iter()
                        .map(|p| p.partition_id)
                        .collect();
                }
                let in_bounds = |v: &Datum| {
                    let lo_ok = match lower {
                        Bound::Unbounded => true,
                        Bound::Included(l) => cmp_partition_datum(v, l).is_ge(),
                        Bound::Excluded(l) => cmp_partition_datum(v, l).is_gt(),
                    };
                    let hi_ok = match upper {
                        Bound::Unbounded => true,
                        Bound::Included(h) => cmp_partition_datum(v, h).is_le(),
                        Bound::Excluded(h) => cmp_partition_datum(v, h).is_lt(),
                    };
                    lo_ok && hi_ok
                };
                lists
                    .iter()
                    .filter(|l| l.is_default || l.values.iter().any(|t| in_bounds(&t[0])))
                    .map(|l| l.partition_id)
                    .collect()
            }
        }
    }

    /// Multi-column tuple range pruning for `RANGE COLUMNS (c1, c2, ...)`.
    pub fn prune_range_columns(
        &self,
        lower: Bound<&[Datum]>,
        upper: Bound<&[Datum]>,
    ) -> Vec<u32> {
        let PartitionStrategy::RangeColumns { columns, ranges } = &self.strategy else {
            return self
                .all_active_placements()
                .into_iter()
                .map(|p| p.partition_id)
                .collect();
        };
        let arity = columns.len();
        let valid = |b: Bound<&[Datum]>| match b {
            Bound::Unbounded => true,
            Bound::Included(s) | Bound::Excluded(s) => s.len() == arity,
        };
        if !valid(lower) || !valid(upper) {
            return self
                .all_active_placements()
                .into_iter()
                .map(|p| p.partition_id)
                .collect();
        }
        let mut out = Vec::new();
        let mut prev_upper: Option<&[Option<Datum>]> = None;
        for r in ranges {
            let below = match lower {
                Bound::Included(l) | Bound::Excluded(l) => {
                    cmp_val_tuple_vs_upper(l, &r.upper_bounds).is_ge()
                }
                Bound::Unbounded => false,
            };
            let above = match (prev_upper, upper) {
                (Some(p), Bound::Included(h)) => cmp_val_tuple_vs_upper(h, p).is_lt(),
                (Some(p), Bound::Excluded(h)) => cmp_val_tuple_vs_upper(h, p).is_le(),
                _ => false,
            };
            if !below && !above {
                out.push(r.partition_id);
            }
            prev_upper = Some(&r.upper_bounds);
        }
        out
    }

    fn next_partition_id(&self) -> DbResult<u32> {
        self.placements
            .iter()
            .map(|p| p.partition_id)
            .max()
            .map_or(Some(0), |m| m.checked_add(1))
            .ok_or_else(|| sem("partition id overflow"))
    }

    fn ensure_new_partition_name(&self, name: &str, cell_id: &str) -> DbResult<()> {
        if name.trim().is_empty() || cell_id.trim().is_empty() {
            return Err(sem("partition name and cell_id must be non-empty"));
        }
        if self
            .placements
            .iter()
            .any(|p| p.name.eq_ignore_ascii_case(name) && p.state != PartitionState::Retired)
        {
            return Err(sem(format!("duplicate partition name '{name}'")));
        }
        Ok(())
    }

    /// `ALTER TABLE ... ADD PARTITION (PARTITION name VALUES LESS THAN (...))`
    pub fn add_range_partition(
        &mut self,
        name: String,
        upper_bound: Option<Datum>,
        cell_id: String,
    ) -> DbResult<u32> {
        self.ensure_new_partition_name(&name, &cell_id)?;
        if upper_bound.as_ref().is_some_and(Datum::is_null) {
            return Err(sem(format!("bad RANGE bound on '{name}'")));
        }
        let pid = self.next_partition_id()?;
        let ranges = match &mut self.strategy {
            PartitionStrategy::Range { ranges, .. }
            | PartitionStrategy::RangeExpr { ranges, .. } => ranges,
            _ => {
                return Err(DbError::Unsupported(
                    "ADD RANGE PARTITION requires a RANGE partitioned table".into(),
                ));
            }
        };
        if ranges.len() >= MAX_PARTITIONS {
            return Err(sem(format!("maximum partition count ({MAX_PARTITIONS}) exceeded")));
        }
        if let Some(last) = ranges.last() {
            match (&last.upper_bound, &upper_bound) {
                (None, _) => {
                    return Err(sem(
                        "MAXVALUE can only be used in last partition definition",
                    ));
                }
                (Some(prev), Some(next)) if cmp_partition_datum(next, prev).is_le() => {
                    return Err(sem(format!(
                        "VALUES LESS THAN value for '{name}' must be strictly increasing"
                    )));
                }
                _ => {}
            }
        }
        ranges.push(RangePartitionDef {
            partition_id: pid,
            name: name.clone(),
            upper_bound,
        });
        self.placements.push(PartitionPlacement {
            partition_id: pid,
            name,
            cell_id,
            state: PartitionState::Active,
        });
        self.epoch = self.epoch.saturating_add(1);
        Ok(pid)
    }

    /// `ALTER TABLE ... ADD PARTITION (PARTITION name VALUES LESS THAN (v1, v2, ...))` for `RANGE COLUMNS`.
    pub fn add_range_columns_partition(
        &mut self,
        name: String,
        upper_bounds: Vec<Option<Datum>>,
        cell_id: String,
    ) -> DbResult<u32> {
        self.ensure_new_partition_name(&name, &cell_id)?;
        let pid = self.next_partition_id()?;
        let PartitionStrategy::RangeColumns { columns, ranges } = &mut self.strategy else {
            return Err(DbError::Unsupported(
                "ADD RANGE COLUMNS PARTITION requires a RANGE COLUMNS partitioned table".into(),
            ));
        };
        if ranges.len() >= MAX_PARTITIONS {
            return Err(sem(format!("maximum partition count ({MAX_PARTITIONS}) exceeded")));
        }
        if upper_bounds.len() != columns.len() {
            return Err(sem(format!(
                "RANGE COLUMNS partition '{name}' bound arity {} != {}",
                upper_bounds.len(),
                columns.len()
            )));
        }
        if upper_bounds
            .iter()
            .any(|b| b.as_ref().is_some_and(Datum::is_null))
        {
            return Err(sem(format!("NULL not allowed in RANGE COLUMNS bound '{name}'")));
        }
        if let Some(last) = ranges.last()
            && cmp_bound_tuples(&upper_bounds, &last.upper_bounds).is_le()
        {
            return Err(sem(format!(
                "VALUES LESS THAN tuple for '{name}' must be strictly increasing"
            )));
        }
        ranges.push(RangeColumnsPartitionDef {
            partition_id: pid,
            name: name.clone(),
            upper_bounds,
        });
        self.placements.push(PartitionPlacement {
            partition_id: pid,
            name,
            cell_id,
            state: PartitionState::Active,
        });
        self.epoch = self.epoch.saturating_add(1);
        Ok(pid)
    }

    /// `ALTER TABLE ... ADD PARTITION (PARTITION name VALUES IN (...))` for `LIST` / `LIST COLUMNS`.
    pub fn add_list_partition(
        &mut self,
        name: String,
        values: Vec<Vec<Datum>>,
        is_default: bool,
        cell_id: String,
    ) -> DbResult<u32> {
        self.ensure_new_partition_name(&name, &cell_id)?;
        let pid = self.next_partition_id()?;
        let PartitionStrategy::List { columns, lists, .. } = &mut self.strategy else {
            return Err(DbError::Unsupported(
                "ADD LIST PARTITION requires a LIST partitioned table".into(),
            ));
        };
        if lists.len() >= MAX_PARTITIONS {
            return Err(sem(format!("maximum partition count ({MAX_PARTITIONS}) exceeded")));
        }
        if is_default && lists.iter().any(|l| l.is_default) {
            return Err(sem("DEFAULT LIST partition already exists"));
        }
        if !is_default && values.is_empty() {
            return Err(sem(format!("LIST partition '{name}' requires at least one value")));
        }
        let existing_total: usize = lists.iter().map(|l| l.values.len()).sum();
        if existing_total.saturating_add(values.len()) > MAX_LIST_VALUES_TOTAL {
            return Err(sem(format!(
                "maximum LIST partition values ({MAX_LIST_VALUES_TOTAL}) exceeded"
            )));
        }
        let mut enc_buf = BytesMut::with_capacity(columns.len() * 16);
        let mut seen_existing: BTreeSet<Vec<u8>> = BTreeSet::new();
        for l in lists.iter() {
            for prev in &l.values {
                seen_existing.insert(encode_list_tuple_key(prev, &mut enc_buf));
            }
        }
        let mut seen_new: BTreeSet<Vec<u8>> = BTreeSet::new();
        for tup in &values {
            if tup.len() != columns.len() {
                return Err(sem(format!(
                    "LIST partition '{name}' value arity {} != {}",
                    tup.len(),
                    columns.len()
                )));
            }
            let key = encode_list_tuple_key(tup, &mut enc_buf);
            if seen_existing.contains(&key) {
                return Err(sem(format!(
                    "duplicate value {:?} already belongs to another LIST partition",
                    tup
                )));
            }
            if !seen_new.insert(key) {
                return Err(sem(format!(
                    "duplicate value {:?} in LIST partition '{name}'",
                    tup
                )));
            }
        }
        lists.push(ListPartitionDef {
            partition_id: pid,
            name: name.clone(),
            values,
            is_default,
        });
        self.placements.push(PartitionPlacement {
            partition_id: pid,
            name,
            cell_id,
            state: PartitionState::Active,
        });
        self.epoch = self.epoch.saturating_add(1);
        Ok(pid)
    }

    /// `ALTER TABLE ... DROP PARTITION <name>` for `RANGE` / `RANGE COLUMNS` / `LIST`.
    /// Returns the removed [`PartitionPlacement`] so callers can purge rows on its shard.
    pub fn drop_partition(&mut self, name: &str) -> DbResult<PartitionPlacement> {
        let pid = match &mut self.strategy {
            PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => {
                return Err(DbError::Unsupported(
                    "DROP PARTITION can only be used on RANGE/LIST partitioned tables".into(),
                ));
            }
            PartitionStrategy::Range { ranges, .. }
            | PartitionStrategy::RangeExpr { ranges, .. } => {
                if ranges.len() <= 1 {
                    return Err(sem("cannot remove all partitions, use DROP TABLE instead"));
                }
                let pos = ranges
                    .iter()
                    .position(|r| r.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| sem(format!("partition '{name}' not found")))?;
                ranges.remove(pos).partition_id
            }
            PartitionStrategy::RangeColumns { ranges, .. } => {
                if ranges.len() <= 1 {
                    return Err(sem("cannot remove all partitions, use DROP TABLE instead"));
                }
                let pos = ranges
                    .iter()
                    .position(|r| r.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| sem(format!("partition '{name}' not found")))?;
                ranges.remove(pos).partition_id
            }
            PartitionStrategy::List { lists, .. } => {
                if lists.len() <= 1 {
                    return Err(sem("cannot remove all partitions, use DROP TABLE instead"));
                }
                let pos = lists
                    .iter()
                    .position(|l| l.name.eq_ignore_ascii_case(name))
                    .ok_or_else(|| sem(format!("partition '{name}' not found")))?;
                lists.remove(pos).partition_id
            }
        };
        let ppos = self
            .placements
            .iter()
            .position(|p| p.partition_id == pid)
            .ok_or_else(|| sem(format!("placement for partition '{name}' not found")))?;
        let removed = self.placements.remove(ppos);
        self.epoch = self.epoch.saturating_add(1);
        Ok(removed)
    }

    /// `ALTER TABLE ... TRUNCATE PARTITION <name>`: validates target partition, bumps epoch,
    /// and returns its [`PartitionPlacement`] so callers can delete all rows belonging to `pid`.
    pub fn truncate_partition(&mut self, name: &str) -> DbResult<PartitionPlacement> {
        let pl = self
            .find_partition(name)
            .cloned()
            .ok_or_else(|| sem(format!("partition '{name}' not found")))?;
        self.epoch = self.epoch.saturating_add(1);
        Ok(pl)
    }

    pub fn split_range_partition(
        &mut self,
        target: &str,
        bound: Datum,
        left: String,
        right: String,
        dst: String,
    ) -> DbResult<(u32, u32)> {
        if bound.is_null()
            || left.trim().is_empty()
            || right.trim().is_empty()
            || dst.trim().is_empty()
            || left.eq_ignore_ascii_case(&right)
        {
            return Err(sem("invalid SPLIT bound/names"));
        }
        let rpid = self.next_partition_id()?;
        let ranges = match &mut self.strategy {
            PartitionStrategy::Range { ranges, .. }
            | PartitionStrategy::RangeExpr { ranges, .. } => ranges,
            _ => return Err(DbError::Unsupported("SPLIT requires RANGE".into())),
        };
        if ranges.len() >= MAX_PARTITIONS {
            return Err(sem("invalid RANGE partition count"));
        }
        let pos = ranges
            .iter()
            .position(|r| r.name.eq_ignore_ascii_case(target))
            .ok_or_else(|| sem(format!("partition '{target}' not found")))?;
        let dup = ranges.iter().enumerate().any(|(i, r)| {
            i != pos && (r.name.eq_ignore_ascii_case(&left) || r.name.eq_ignore_ascii_case(&right))
        });
        if dup {
            return Err(sem("child name collides"));
        }
        let lo_bad = pos > 0
            && ranges[pos - 1]
                .upper_bound
                .as_ref()
                .is_some_and(|p| cmp_partition_datum(&bound, p).is_le());
        let hi_bad = ranges[pos]
            .upper_bound
            .as_ref()
            .is_some_and(|u| cmp_partition_datum(&bound, u).is_ge());
        if lo_bad || hi_bad {
            return Err(sem("split point out of bounds"));
        }
        let lpid = ranges[pos].partition_id;
        let orig = ranges[pos].upper_bound.replace(bound);
        ranges[pos].name = left.clone();
        ranges.insert(
            pos + 1,
            RangePartitionDef {
                partition_id: rpid,
                name: right.clone(),
                upper_bound: orig,
            },
        );
        if let Some(pl) = self.placements.iter_mut().find(|p| p.partition_id == lpid) {
            (pl.name, pl.state) = (left, PartitionState::Active);
        }
        self.placements.push(PartitionPlacement {
            partition_id: rpid,
            name: right,
            cell_id: dst,
            state: PartitionState::Active,
        });
        self.epoch = self.epoch.saturating_add(1);
        Ok((lpid, rpid))
    }

    pub fn show_partition_clause(&self) -> String {
        match &self.strategy {
            PartitionStrategy::Hash {
                columns,
                algo,
                num_partitions: n,
            } => match algo {
                HashAlgo::ConsistentFmix => format!(
                    "PARTITION BY HASH ({}) CONSISTENT PARTITIONS {n}",
                    fmt_cols_backtick(columns)
                ),
                HashAlgo::ModInt => format!(
                    "PARTITION BY HASH ({}) PARTITIONS {n}",
                    fmt_cols_backtick(columns)
                ),
            },
            PartitionStrategy::Key {
                columns,
                num_partitions: n,
            } => format!(
                "PARTITION BY KEY ({}) PARTITIONS {n}",
                fmt_cols_backtick(columns)
            ),
            PartitionStrategy::Range { column, ranges } => {
                let ds = ranges
                    .iter()
                    .map(|r| {
                        let v = match &r.upper_bound {
                            Some(d) => format!("({})", fmt_datum_literal(d)),
                            None => "MAXVALUE".into(),
                        };
                        format!("PARTITION `{}` VALUES LESS THAN {v}", esc_ident(&r.name))
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("PARTITION BY RANGE (`{}`) ({ds})", esc_ident(column))
            }
            PartitionStrategy::RangeExpr {
                column,
                expr,
                ranges,
            } => {
                let ds = ranges
                    .iter()
                    .map(|r| {
                        let v = match &r.upper_bound {
                            Some(d) => format!("({})", fmt_datum_literal(d)),
                            None => "MAXVALUE".into(),
                        };
                        format!("PARTITION `{}` VALUES LESS THAN {v}", esc_ident(&r.name))
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("PARTITION BY RANGE ({}) ({ds})", expr.sql_expr(column))
            }
            PartitionStrategy::RangeColumns { columns, ranges } => {
                let ds = ranges
                    .iter()
                    .map(|r| {
                        let tup = r
                            .upper_bounds
                            .iter()
                            .map(fmt_opt_bound)
                            .collect::<Vec<_>>()
                            .join(", ");
                        format!(
                            "PARTITION `{}` VALUES LESS THAN ({tup})",
                            esc_ident(&r.name)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                format!(
                    "PARTITION BY RANGE COLUMNS ({}) ({ds})",
                    fmt_cols_backtick(columns)
                )
            }
            PartitionStrategy::List {
                columns,
                is_columns,
                lists,
            } => {
                let ds = lists
                    .iter()
                    .map(|l| {
                        if l.is_default {
                            format!("PARTITION `{}` VALUES IN (DEFAULT)", esc_ident(&l.name))
                        } else {
                            let vals = l
                                .values
                                .iter()
                                .map(|t| {
                                    if t.len() == 1 {
                                        fmt_datum_literal(&t[0])
                                    } else {
                                        let inner = t
                                            .iter()
                                            .map(fmt_datum_literal)
                                            .collect::<Vec<_>>()
                                            .join(", ");
                                        format!("({inner})")
                                    }
                                })
                                .collect::<Vec<_>>()
                                .join(", ");
                            format!("PARTITION `{}` VALUES IN ({vals})", esc_ident(&l.name))
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let kind = if *is_columns { "LIST COLUMNS" } else { "LIST" };
                format!(
                    "PARTITION BY {kind} ({}) ({ds})",
                    fmt_cols_backtick(columns)
                )
            }
        }
    }

    /// Build MySQL 8.0 `INFORMATION_SCHEMA.PARTITIONS`-aligned metadata rows in logical partition order.
    pub fn info_rows(&self) -> Vec<PartitionInfoRow> {
        self.info_rows_with_stats(&std::collections::HashMap::new())
    }

    /// Build MySQL 8.0 `INFORMATION_SCHEMA.PARTITIONS`-aligned metadata rows in logical partition order,
    /// populating optional per-partition `(table_rows, data_length)` when statistics are available.
    pub fn info_rows_with_stats(
        &self,
        stats_by_pid: &std::collections::HashMap<u32, (u64, u64)>,
    ) -> Vec<PartitionInfoRow> {
        let (method, expr) = match &self.strategy {
            PartitionStrategy::Hash { columns, .. } => ("HASH", fmt_cols_backtick(columns)),
            PartitionStrategy::Key { columns, .. } => ("KEY", fmt_cols_backtick(columns)),
            PartitionStrategy::Range { column, .. } => ("RANGE", format!("`{}`", esc_ident(column))),
            PartitionStrategy::RangeExpr { column, expr, .. } => ("RANGE", expr.sql_expr(column)),
            PartitionStrategy::RangeColumns { columns, .. } => {
                ("RANGE COLUMNS", fmt_cols_backtick(columns))
            }
            PartitionStrategy::List {
                columns,
                is_columns,
                ..
            } => (
                if *is_columns { "LIST COLUMNS" } else { "LIST" },
                fmt_cols_backtick(columns),
            ),
        };
        let desc_for = |pid: u32| -> Option<String> {
            match &self.strategy {
                PartitionStrategy::Hash { .. } | PartitionStrategy::Key { .. } => None,
                PartitionStrategy::Range { ranges, .. }
                | PartitionStrategy::RangeExpr { ranges, .. } => ranges
                    .iter()
                    .find(|r| r.partition_id == pid)
                    .map(|r| fmt_opt_bound(&r.upper_bound)),
                PartitionStrategy::RangeColumns { ranges, .. } => ranges
                    .iter()
                    .find(|r| r.partition_id == pid)
                    .map(|r| {
                        r.upper_bounds
                            .iter()
                            .map(fmt_opt_bound)
                            .collect::<Vec<_>>()
                            .join(", ")
                    }),
                PartitionStrategy::List { lists, .. } => lists
                    .iter()
                    .find(|l| l.partition_id == pid)
                    .map(|l| {
                        if l.is_default {
                            "DEFAULT".into()
                        } else {
                            l.values
                                .iter()
                                .map(|t| {
                                    if t.len() == 1 {
                                        fmt_datum_literal(&t[0])
                                    } else {
                                        format!(
                                            "({})",
                                            t.iter()
                                                .map(fmt_datum_literal)
                                                .collect::<Vec<_>>()
                                                .join(", ")
                                        )
                                    }
                                })
                                .collect::<Vec<_>>()
                                .join(", ")
                        }
                    }),
            }
        };
        self.ordered_active_placements()
            .into_iter()
            .enumerate()
            .map(|(i, pl)| {
                let (table_rows, data_length) = stats_by_pid
                    .get(&pl.partition_id)
                    .map_or((None, None), |&(r, b)| (Some(r), Some(b)));
                PartitionInfoRow {
                    partition_name: pl.name.clone(),
                    partition_ordinal_position: (i + 1) as u32,
                    partition_method: method.into(),
                    partition_expression: expr.clone(),
                    partition_description: desc_for(pl.partition_id),
                    partition_id: pl.partition_id,
                    cell_id: pl.cell_id.clone(),
                    state: pl.state,
                    epoch: self.epoch,
                    table_rows,
                    data_length,
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ColumnDef;
    use simpledb_common::{Collation, DataType};

    fn mk_col(col_id: u16, name: &str, data_type: DataType, auto_increment: bool) -> ColumnDef {
        ColumnDef {
            col_id,
            name: name.into(),
            data_type,
            declared_type: None,
            nullable: false,
            default_expr_sql: None,
            on_update_precision: None,
            auto_increment,
            generated: None,
            collation: Collation::Utf8mb4Bin,
            comment: None,
        }
    }

    fn mk_schema(cols: Vec<ColumnDef>, pk: Vec<&str>) -> TableSchema {
        TableSchema {
            default_collation: Collation::MysqlGeneralCi,
            table_id: 1,
            db_id: 1,
            name: "t".into(),
            next_col_id: (cols.len() as u16) + 1,
            columns: cols,
            primary_key: pk.into_iter().map(String::from).collect(),
            has_implicit_rowid: false,
            indexes: vec![],
            foreign_keys: vec![],
            check_constraints: vec![],
            has_inbound_fks: false,
            has_triggers: false,
            next_index_id: 1,
            blob_inline_threshold_bytes: 4096,
            partition: None,
            schema_version: 1,
            partition_group: None,
            comment: None,
            created_at_unix: 0,
        }
    }

    #[test]
    fn auto_increment_allowed_on_partitioned_tables() {
        let cells = vec!["c1".into(), "c2".into()];
        let spec = PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 4, &cells).unwrap();
        let schema = mk_schema(vec![mk_col(1, "id", DataType::BigInt, true)], vec!["id"]);
        spec.validate_against_schema(&schema)
            .expect("AUTO_INCREMENT must be allowed on partitioned tables");
    }

    #[test]
    fn list_and_list_columns_routing_pruning_and_ddl() {
        let cells = vec!["c1".into(), "c2".into(), "c3".into()];
        let mut spec = PartitionSpec::new_list(
            vec!["region".into()],
            false,
            vec![
                ("p_us".into(), vec![vec![Datum::Int64(1)], vec![Datum::Int64(2)]], false),
                ("p_eu".into(), vec![vec![Datum::Int64(10)], vec![Datum::Int64(20)]], false),
            ],
            &cells,
        )
        .unwrap();
        let schema = mk_schema(
            vec![
                mk_col(1, "region", DataType::Int, false),
                mk_col(2, "id", DataType::BigInt, true),
            ],
            vec!["region", "id"],
        );
        spec.validate_against_schema(&schema).unwrap();
        assert_eq!(spec.route_values(&[Datum::Int64(1)]).unwrap(), 0);
        assert_eq!(spec.route_values(&[Datum::Int64(20)]).unwrap(), 1);
        assert!(spec.route_values(&[Datum::Int64(99)]).is_err());
        assert_eq!(
            spec.prune_range(Bound::Included(&Datum::Int64(5)), Bound::Included(&Datum::Int64(15))),
            vec![1]
        );
        assert!(spec.show_partition_clause().contains("PARTITION BY LIST (`region`)"));

        // ADD PARTITION, duplicate value rejection, TRUNCATE PARTITION, DROP PARTITION
        let p_ap = spec
            .add_list_partition("p_ap".into(), vec![vec![Datum::Int64(30)]], false, "c3".into())
            .unwrap();
        assert_eq!(spec.route_values(&[Datum::Int64(30)]).unwrap(), p_ap);
        assert!(
            spec.add_list_partition("p_dup".into(), vec![vec![Datum::Int64(10)]], false, "c1".into())
                .is_err()
        );
        let trunc = spec.truncate_partition("p_eu").unwrap();
        assert_eq!(trunc.partition_id, 1);
        let dropped = spec.drop_partition("p_eu").unwrap();
        assert_eq!(dropped.partition_id, 1);
        assert!(spec.route_values(&[Datum::Int64(10)]).is_err());

        // Multi-column LIST COLUMNS
        let lc = PartitionSpec::new_list(
            vec!["region".into(), "tier".into()],
            true,
            vec![
                (
                    "p_us_pro".into(),
                    vec![vec![Datum::String("us".into()), Datum::Int64(1)]],
                    false,
                ),
                ("p_def".into(), vec![], true),
            ],
            &cells,
        )
        .unwrap();
        assert_eq!(
            lc.route_values(&[Datum::String("us".into()), Datum::Int64(1)])
                .unwrap(),
            0
        );
        assert_eq!(
            lc.route_values(&[Datum::String("eu".into()), Datum::Int64(9)])
                .unwrap(),
            1
        );
        assert!(lc.show_partition_clause().contains("PARTITION BY LIST COLUMNS"));
    }

    #[test]
    fn multi_column_range_columns_routing_pruning_and_ddl() {
        let cells = vec!["c1".into(), "c2".into()];
        let mut spec = PartitionSpec::new_range_columns(
            vec!["a".into(), "b".into()],
            vec![
                ("p0".into(), vec![Some(Datum::Int64(10)), Some(Datum::Int64(5))]),
                ("p1".into(), vec![Some(Datum::Int64(20)), Some(Datum::Int64(5))]),
            ],
            &cells,
        )
        .unwrap();
        assert_eq!(spec.route_values(&[Datum::Int64(10), Datum::Int64(3)]).unwrap(), 0);
        assert_eq!(spec.route_values(&[Datum::Int64(10), Datum::Int64(5)]).unwrap(), 1);
        assert_eq!(spec.route_values(&[Datum::Int64(19), Datum::Int64(999)]).unwrap(), 1);
        assert!(spec.route_values(&[Datum::Int64(20), Datum::Int64(5)]).is_err());

        // Leading-column pruning preserves boundary partition p0 when a >= 10, prunes when a > 10.
        assert_eq!(spec.prune_range(Bound::Included(&Datum::Int64(10)), Bound::Unbounded), vec![0, 1]);
        assert_eq!(spec.prune_range(Bound::Excluded(&Datum::Int64(10)), Bound::Unbounded), vec![1]);
        assert_eq!(spec.prune_range(Bound::Unbounded, Bound::Excluded(&Datum::Int64(10))), vec![0]);

        // Multi-column tuple pruning
        let lo = [Datum::Int64(10), Datum::Int64(5)];
        assert_eq!(spec.prune_range_columns(Bound::Included(&lo), Bound::Unbounded), vec![1]);

        // ADD PARTITION with MAXVALUE + DROP PARTITION
        let pmax = spec
            .add_range_columns_partition("pmax".into(), vec![None, None], "c2".into())
            .unwrap();
        assert_eq!(spec.route_values(&[Datum::Int64(999), Datum::Int64(1)]).unwrap(), pmax);
        assert!(
            spec.add_range_columns_partition("p_after_max".into(), vec![None, None], "c1".into())
                .is_err()
        );
        let dropped = spec.drop_partition("p0").unwrap();
        assert_eq!(dropped.name, "p0");
        assert!(spec.show_partition_clause().contains("PARTITION BY RANGE COLUMNS (`a`, `b`)"));
    }

    #[test]
    fn monotonic_range_expr_year_to_days_unix_timestamp() {
        let cells = vec!["c1".into(), "c2".into()];
        // Verify MySQL TO_DAYS('2007-10-07') == 733321 and TO_DAYS('1970-01-01') == 719528.
        assert_eq!(
            RangeExpr::ToDays.eval(&Datum::Date(0)).unwrap(),
            Datum::Int64(719_528)
        );
        assert_eq!(
            RangeExpr::ToDays.eval(&Datum::String("2007-10-07".into())).unwrap(),
            Datum::Int64(733_321)
        );
        assert_eq!(
            RangeExpr::Year.eval(&Datum::String("2024-06-15 12:30:00".into())).unwrap(),
            Datum::Int64(2024)
        );
        assert_eq!(
            RangeExpr::UnixTimestamp.eval(&Datum::Timestamp(1_700_000_000_123_456)).unwrap(),
            Datum::Int64(1_700_000_000)
        );
        assert_eq!(
            RangeExpr::parse_column_expr("YEAR(`created_at`)"),
            Some((RangeExpr::Year, "created_at".into()))
        );

        let mut spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::Year,
            vec![
                ("p2023".into(), Some(Datum::Int64(2024))),
                ("p2024".into(), Some(Datum::Int64(2025))),
            ],
            &cells,
        )
        .unwrap();
        assert_eq!(
            spec.route_values(&[Datum::String("2023-12-31".into())]).unwrap(),
            0
        );
        assert_eq!(
            spec.route_values(&[Datum::String("2024-01-01".into())]).unwrap(),
            1
        );
        // Pruning on raw Date/String bounds converts monotonically to YEAR(dt).
        let lo = Datum::String("2024-02-01".into());
        let hi = Datum::String("2024-11-30".into());
        assert_eq!(spec.prune_range(Bound::Excluded(&lo), Bound::Excluded(&hi)), vec![1]);

        let p2025 = spec
            .add_range_partition("p2025".into(), Some(Datum::Int64(2026)), "c1".into())
            .unwrap();
        assert_eq!(
            spec.route_values(&[Datum::String("2025-07-04".into())]).unwrap(),
            p2025
        );
        let info = spec.info_rows();
        assert_eq!(info.len(), 3);
        assert_eq!(info[0].partition_method, "RANGE");
        assert_eq!(info[0].partition_expression, "YEAR(`dt`)");
        assert_eq!(info[0].partition_description.as_deref(), Some("2024"));
        assert!(spec.show_partition_clause().contains("PARTITION BY RANGE (YEAR(`dt`))"));

        // Cannot drop the last remaining partition.
        spec.drop_partition("p2023").unwrap();
        spec.drop_partition("p2024").unwrap();
        assert!(spec.drop_partition("p2025").is_err());
    }

    #[test]
    fn part1_to_part5_ast_range_expr_temporal_validation_split_ordinal_modint_and_limit() {
        // PART-1: AST-based RangeExpr parsing handles parens, backticked parens/commas, comments,
        // ANSI_QUOTES, TO_SECONDS, and MONTH cleanly while rejecting malformed inputs.
        assert_eq!(
            RangeExpr::parse_column_expr("(YEAR(c))"),
            Some((RangeExpr::Year, "c".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("((YEAR((c))))"),
            Some((RangeExpr::Year, "c".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("YEAR(`a(b)`)"),
            Some((RangeExpr::Year, "a(b)".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("YEAR(`a,b`)"),
            Some((RangeExpr::Year, "a,b".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("YEAR(`a``b`)"),
            Some((RangeExpr::Year, "a`b".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr(r#"YEAR("created_at")"#),
            Some((RangeExpr::Year, "created_at".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("YEAR(/* note */ created_at)"),
            Some((RangeExpr::Year, "created_at".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("TO_SECONDS(ts)"),
            Some((RangeExpr::ToSeconds, "ts".into()))
        );
        assert_eq!(
            RangeExpr::parse_column_expr("MONTH(dt)"),
            Some((RangeExpr::Month, "dt".into()))
        );
        assert_eq!(RangeExpr::parse_column_expr("YEAR(a, b)"), None);
        assert_eq!(RangeExpr::parse_column_expr("YEAR('2024-01-01')"), None);
        assert_eq!(RangeExpr::parse_column_expr("YEAR(a) + 1"), None);

        // PART-2: Invalid dates rejected (never rolled into March!), RFC3339 & compact YYYYMMDD work,
        // TO_SECONDS & MONTH evaluate accurately, and YEAR rejects out-of-range integers.
        assert!(
            RangeExpr::ToDays
                .eval(&Datum::String("2024-02-31".into()))
                .is_err(),
            "2024-02-31 must be rejected, not rolled to March"
        );
        assert!(
            RangeExpr::Year
                .eval(&Datum::String("2023-02-29".into()))
                .is_err(),
            "2023-02-29 (non-leap year) must be rejected"
        );
        assert_eq!(
            RangeExpr::Year.eval(&Datum::String("20240615".into())).unwrap(),
            Datum::Int64(2024)
        );
        assert_eq!(
            RangeExpr::Month.eval(&Datum::String("2024-06-15".into())).unwrap(),
            Datum::Int64(6)
        );
        assert_eq!(
            RangeExpr::ToSeconds
                .eval(&Datum::String("2009-11-29".into()))
                .unwrap(),
            Datum::Int64(63_426_672_000)
        );
        assert_eq!(
            RangeExpr::UnixTimestamp
                .eval(&Datum::String("2024-06-15T12:00:00+08:00".into()))
                .unwrap(),
            Datum::Int64(1_718_424_000)
        );
        assert_eq!(RangeExpr::Year.eval(&Datum::Int64(0)).unwrap(), Datum::Int64(0));
        assert_eq!(RangeExpr::Year.eval(&Datum::Int64(2024)).unwrap(), Datum::Int64(2024));
        assert!(RangeExpr::Year.eval(&Datum::Int64(20240615)).is_err());
        assert!(RangeExpr::Year.eval(&Datum::Int64(1800)).is_err());

        // Non-monotonic MONTH pruning: prunes within same year, preserves all across year boundary!
        let cells = vec!["c1".into(), "c2".into(), "c3".into()];
        let month_spec = PartitionSpec::new_range_expr(
            "dt".into(),
            RangeExpr::Month,
            vec![
                ("q1".into(), Some(Datum::Int64(4))),
                ("q2".into(), Some(Datum::Int64(7))),
                ("q34".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let d_feb = Datum::String("2024-02-01".into());
        let d_mar = Datum::String("2024-03-15".into());
        assert_eq!(
            month_spec.prune_range(Bound::Included(&d_feb), Bound::Included(&d_mar)),
            vec![0]
        );
        let d_dec_prev = Datum::String("2023-12-01".into());
        assert_eq!(
            month_spec.prune_range(Bound::Included(&d_dec_prev), Bound::Included(&d_feb)),
            vec![0, 1, 2],
            "cross-year MONTH range must not over-prune"
        );

        // PART-3: SPLIT PARTITION keeps info_rows() in exact logical ordinal order + populates optional stats!
        let mut range_spec = PartitionSpec::new_range(
            "id".into(),
            vec![
                ("p0".into(), Some(Datum::Int64(100))),
                ("p1".into(), Some(Datum::Int64(200))),
                ("pmax".into(), None),
            ],
            &cells,
        )
        .unwrap();
        let (_lpid, rpid) = range_spec
            .split_range_partition("p0", Datum::Int64(50), "p0_a".into(), "p0_b".into(), "c2".into())
            .unwrap();
        let rows = range_spec.info_rows();
        let names_and_ords: Vec<(&str, u32)> = rows
            .iter()
            .map(|r| (r.partition_name.as_str(), r.partition_ordinal_position))
            .collect();
        assert_eq!(
            names_and_ords,
            vec![("p0_a", 1), ("p0_b", 2), ("p1", 3), ("pmax", 4)],
            "PART-3: info_rows() must stay in logical range order after SPLIT PARTITION"
        );
        assert_eq!(rows[1].partition_id, rpid);
        assert_eq!(rows[1].table_rows, None);
        let mut stats = std::collections::HashMap::new();
        stats.insert(rpid, (1234, 65536));
        let rows_with_stats = range_spec.info_rows_with_stats(&stats);
        assert_eq!(rows_with_stats[1].table_rows, Some(1234));
        assert_eq!(rows_with_stats[1].data_length, Some(65536));

        // PART-4: HashAlgo::ModInt explicitly handles UInt64 > i64::MAX without falling back to fmix64!
        let mod_spec =
            PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 7, &cells).unwrap();
        for u in [
            (i64::MAX as u64) + 1,
            10_000_000_000_000_000_000u64,
            u64::MAX,
        ] {
            assert_eq!(
                mod_spec.route_values(&[Datum::UInt64(u)]).unwrap(),
                (u % 7) as u32,
                "PART-4: ModInt UInt64({u}) must compute u % n"
            );
        }

        // PART-5: Shared MAX_PARTITIONS = 8192 allows >4096 and rejects >8192.
        assert_eq!(MAX_PARTITIONS, 8192);
        assert!(PartitionSpec::new_hash(vec!["id".into()], HashAlgo::ModInt, 5000, &cells).is_ok());
        assert!(
            PartitionSpec::new_hash(
                vec!["id".into()],
                HashAlgo::ModInt,
                (MAX_PARTITIONS as u32) + 1,
                &cells
            )
            .is_err()
        );
    }

    #[test]
    fn cd09_range_expr_deep_nesting_and_token_limit_fail_safely() {
        // Valid shallow nesting still parses cleanly.
        assert_eq!(
            RangeExpr::parse_column_expr("(((YEAR((`created_at`)))))"),
            Some((RangeExpr::Year, "created_at".into()))
        );
        // 50,000 nested parens must return None cleanly without stack overflow.
        let deep = format!("{}YEAR(id){}", "(".repeat(50_000), ")".repeat(50_000));
        assert_eq!(RangeExpr::parse_column_expr(&deep), None);
        // Depth >= 16 must also be rejected cleanly even when token count <= 64.
        let depth17 = format!("{}YEAR(id){}", "(".repeat(17), ")".repeat(17));
        assert_eq!(RangeExpr::parse_column_expr(&depth17), None);
        // > 64 tokens must be rejected by tokenizer.
        let many_args = format!("YEAR({})", vec!["a"; 40].join(","));
        assert_eq!(RangeExpr::parse_column_expr(&many_args), None);
    }

    #[test]
    fn cd16_list_values_cap_and_fast_dedup() {
        let cells = vec!["c1".into()];
        // Large valid LIST partition (10,000 distinct values) validates quickly via BTreeSet (O(V log V)).
        let vals: Vec<Vec<Datum>> = (0..10_000i64).map(|i| vec![Datum::Int64(i)]).collect();
        let mut spec = PartitionSpec::new_list(
            vec!["k".into()],
            false,
            vec![("p0".into(), vals, false)],
            &cells,
        )
        .unwrap();
        // Duplicate value across partitions rejected in add_list_partition.
        assert!(spec
            .add_list_partition("p1".into(), vec![vec![Datum::Int64(9999)]], false, "c1".into())
            .is_err());
        // Duplicate intra-partition value rejected in add_list_partition.
        assert!(spec
            .add_list_partition(
                "p1".into(),
                vec![vec![Datum::Int64(20_000)], vec![Datum::UInt64(20_000)]],
                false,
                "c1".into(),
            )
            .is_err());
        // Exceeding MAX_LIST_VALUES_TOTAL rejected on both new_list and add_list_partition.
        let over_cap: Vec<Vec<Datum>> = (0..=(MAX_LIST_VALUES_TOTAL as i64))
            .map(|i| vec![Datum::Int64(i)])
            .collect();
        assert!(
            PartitionSpec::new_list(
                vec!["k".into()],
                false,
                vec![("p0".into(), over_cap, false)],
                &cells,
            )
            .is_err()
        );
        let overflow_add: Vec<Vec<Datum>> = (100_000..100_000 + (MAX_LIST_VALUES_TOTAL as i64))
            .map(|i| vec![Datum::Int64(i)])
            .collect();
        assert!(
            spec.add_list_partition("p_big".into(), overflow_add, false, "c1".into())
                .is_err()
        );
    }
}
