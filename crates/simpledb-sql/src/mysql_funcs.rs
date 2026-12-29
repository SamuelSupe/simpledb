//! Extended MySQL 8.4 scalar functions: Date/Time, Interval, String, Regexp, Math, Hash, Utility, and JSON.
use crate::expr::{self, RowScope, cmp_datum_collation, eval_expr, pair_col};
use base64::Engine as _;
use bigdecimal::{BigDecimal, RoundingMode};
use chrono::{DateTime, Datelike, Duration as ChronoDuration, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc, Weekday};
use rand::{Rng, RngCore, SeedableRng, rngs::StdRng};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::Value as Jv;
use sha2::Digest;
use simpledb_common::jsonb::{Jsonb, PathSegment};
use simpledb_common::types::{days_since_epoch, parse_timestamp_str};
use simpledb_common::{Collation, DataType as DT, Datum as D, DbError, DbResult};
use sqlparser::ast::{DateTimeField as Dtf, Expr, Interval};
use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{Ipv4Addr, Ipv6Addr};
use std::sync::OnceLock;

const MAX_STR_BYTES: usize = 16 << 20;
const MAX_REGEX_PAT_BYTES: usize = 64 << 10;
const MAX_JSON_MERGE_DEPTH: usize = 128;
const MAX_JSON_MERGE_NODES: usize = 100_000;
const DAY_US: i64 = 86_400_000_000;
const MAX_MYSQL_TIME_US: i64 = (838 * 3600 + 59 * 60 + 59) * 1_000_000;
const CE_TO_MYSQL_DAYS_OFFSET: i64 = 365;

const MONTHS: [&str; 12] = [
    "January", "February", "March", "April", "May", "June",
    "July", "August", "September", "October", "November", "December",
];
const MONTHS_SHORT: [&str; 12] = [
    "Jan", "Feb", "Mar", "Apr", "May", "Jun",
    "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
];
const DAYS: [&str; 7] = [
    "Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday",
];
const DAYS_SHORT: [&str; 7] = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];

tokio::task_local! {
    /// Per-statement PRNG state for seeded `RAND(seed)` calls (keyed by `(expr_site_ptr, seed)`).
    /// Wave 2 executors may wrap statement execution in [`scope_stmt_rand`] for strict task-local isolation.
    pub(crate) static STMT_RAND_STATE: RefCell<HashMap<(usize, u64), StdRng>>;
}

/// Scope a fresh per-statement `RAND(seed)` PRNG table for `fut`.
#[allow(dead_code)]
pub(crate) async fn scope_stmt_rand<F: std::future::Future>(fut: F) -> F::Output {
    STMT_RAND_STATE.scope(RefCell::new(HashMap::new()), fut).await
}

/// Advance a stateful seeded PRNG slot (initializing from `seed` on first use).
#[allow(dead_code)]
pub(crate) fn eval_rand_seeded(seed: u64, slot: &mut Option<StdRng>) -> f64 {
    slot.get_or_insert_with(|| StdRng::seed_from_u64(seed)).random::<f64>()
}

type RandFallbackTable = Vec<((i64, usize), HashMap<(usize, u64), StdRng>)>;

fn rand_fallback_cache() -> &'static parking_lot::Mutex<RandFallbackTable> {
    static CACHE: OnceLock<parking_lot::Mutex<RandFallbackTable>> = OnceLock::new();
    CACHE.get_or_init(|| parking_lot::Mutex::new(Vec::new()))
}

#[cfg(test)]
pub(crate) fn reset_rand_fallback_state() {
    rand_fallback_cache().lock().clear();
}

fn expr_contains_col_ref(e: &Expr) -> bool {
    use std::ops::ControlFlow::{Break, Continue};
    sqlparser::ast::visit_expressions(e, |sub| {
        if matches!(sub, Expr::Identifier(_) | Expr::CompoundIdentifier(_)) {
            Break(())
        } else {
            Continue(())
        }
    })
    .is_break()
}

fn next_seeded_rand(seed: u64, ae: &[&Expr]) -> f64 {
    // Non-constant argument (e.g. `RAND(col)`): MySQL re-seeds per row.
    if ae.first().is_some_and(|e| expr_contains_col_ref(e)) {
        let mut rng = StdRng::seed_from_u64(seed);
        return rng.random::<f64>();
    }
    let expr_site = ae.first().map_or(0usize, |e| *e as *const Expr as usize);
    let key = (expr_site, seed);
    if let Ok(v) = STMT_RAND_STATE.try_with(|cell| {
        let mut map = cell.borrow_mut();
        map.entry(key)
            .or_insert_with(|| StdRng::seed_from_u64(seed))
            .random::<f64>()
    }) {
        return v;
    }
    // Fallback when `STMT_RAND_STATE` is not explicitly scoped: key by the active statement's
    // `(statement_micros, task_local_slot_addr)` so repeated row evaluations within the same
    // statement advance the PRNG deterministically while new statements start fresh.
    let stmt_key = crate::qos::STATEMENT_MICROS
        .try_with(|u| (*u, u as *const i64 as usize))
        .unwrap_or((0, 0));
    let mut cache = rand_fallback_cache().lock();
    if let Some(pos) = cache.iter().position(|(k, _)| *k == stmt_key) {
        let entry = &mut cache[pos].1;
        return entry
            .entry(key)
            .or_insert_with(|| StdRng::seed_from_u64(seed))
            .random::<f64>();
    }
    const MAX_CACHED_STMTS: usize = 32;
    if cache.len() >= MAX_CACHED_STMTS {
        cache.remove(0);
    }
    let mut map = HashMap::new();
    let mut rng = StdRng::seed_from_u64(seed);
    let val = rng.random::<f64>();
    map.insert(key, rng);
    cache.push((stmt_key, map));
    val
}

fn sem(m: impl Into<String>) -> DbError { DbError::SemanticError(m.into()) }
fn typ(m: impl Into<String>) -> DbError { DbError::TypeError(m.into()) }
fn oor(m: impl Into<String>) -> DbError { DbError::DataOutOfRange(m.into()) }
fn unsup(m: impl Into<String>) -> DbError { DbError::Unsupported(m.into()) }
fn lim(m: impl Into<String>) -> DbError { DbError::QueryLimitExceeded(m.into()) }

fn chk_len(n: usize, fn_name: &str) -> DbResult<()> {
    if n > MAX_STR_BYTES { Err(lim(format!("{fn_name} result exceeds max string length ({MAX_STR_BYTES} bytes)"))) } else { Ok(()) }
}

fn d_str(d: &D) -> String { d.to_string_lossy().unwrap_or_default() }

fn stmt_micros() -> i64 {
    crate::qos::STATEMENT_MICROS.try_with(|&u| u).unwrap_or_else(|_| Utc::now().timestamp_micros())
}

pub(crate) fn datum_to_naive_dt(d: &D) -> DbResult<Option<(NaiveDateTime, bool)>> {
    match d {
        D::Null => Ok(None),
        D::Date(days) => {
            let ce = 719_163i32.checked_add(*days).ok_or_else(|| oor("DATE out of range"))?;
            let nd = NaiveDate::from_num_days_from_ce_opt(ce)
                .ok_or_else(|| oor("DATE out of range"))?;
            Ok(Some((nd.and_hms_opt(0, 0, 0).unwrap(), true)))
        }
        D::Timestamp(us) => {
            let dt = DateTime::<Utc>::from_timestamp_micros(*us)
                .ok_or_else(|| oor("TIMESTAMP out of range"))?;
            Ok(Some((dt.naive_utc(), false)))
        }
        D::String(s) => {
            let t = s.trim();
            if let Ok(nd) = NaiveDate::parse_from_str(t, "%Y-%m-%d") {
                return Ok(Some((nd.and_hms_opt(0, 0, 0).unwrap(), true)));
            }
            let us = parse_timestamp_str(t)?;
            let dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| oor("TIMESTAMP out of range"))?;
            Ok(Some((dt.naive_utc(), false)))
        }
        _ => {
            let ts = d.cast_to(&DT::Timestamp)?;
            datum_to_naive_dt(&ts)
        }
    }
}

/// Parses `TIME` strings (`[-][D ]HHH:MM[:SS[.f]]`) into signed microseconds.
pub(crate) fn parse_time_micros(s: &str) -> DbResult<i64> {
    let t = s.trim();
    let (neg, rest) = if let Some(r) = t.strip_prefix('-') { (true, r.trim_start()) } else { (false, t) };
    let (days, time_part) = if let Some((dp, tp)) = rest.split_once(char::is_whitespace) {
        let d: i64 = dp.parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
        if d < 0 {
            return Err(typ(format!("invalid TIME '{s}'")));
        }
        (d, tp.trim_start())
    } else {
        (0i64, rest)
    };
    let parts: Vec<&str> = time_part.split(':').collect();
    if parts.is_empty() || parts.len() > 3 || (days == 0 && parts.len() < 2) {
        return Err(typ(format!("invalid TIME '{s}'")));
    }
    if parts.iter().any(|p| p.starts_with('-') || p.starts_with('+')) {
        return Err(typ(format!("invalid TIME '{s}'")));
    }
    let h_raw: i64 = parts[0].parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
    let m: i64 = if parts.len() >= 2 {
        parts[1].parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?
    } else {
        0
    };
    let (sec, frac_us) = if parts.len() == 3 {
        if let Some((sp, fp)) = parts[2].split_once('.') {
            let sv: i64 = sp.parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
            if fp.is_empty() || !fp.bytes().all(|b| b.is_ascii_digit()) {
                return Err(typ(format!("invalid TIME '{s}'")));
            }
            let mut f = fp.chars().take(6).collect::<String>();
            while f.len() < 6 { f.push('0'); }
            let fv: i64 = f.parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
            (sv, fv)
        } else {
            (parts[2].parse::<i64>().map_err(|_| typ(format!("invalid TIME '{s}'")))?, 0)
        }
    } else {
        (0, 0)
    };
    let total_h = days.checked_mul(24).and_then(|d| d.checked_add(h_raw))
        .ok_or_else(|| oor(format!("TIME '{s}' out of range")))?;
    if !(0..=838).contains(&total_h) || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return Err(oor(format!("TIME '{s}' out of range")));
    }
    let total = (total_h * 3600 + m * 60 + sec) * 1_000_000 + frac_us;
    if total > MAX_MYSQL_TIME_US {
        return Err(oor(format!("TIME '{s}' out of range")));
    }
    Ok(if neg { -total } else { total })
}

fn is_time_only_str(s: &str) -> bool {
    let t = s.trim();
    let rest = t.strip_prefix('-').unwrap_or(t).trim_start();
    if !rest.contains(':') {
        return false;
    }
    if rest.contains('T') || rest.contains('/') {
        return false;
    }
    // Date-time strings have '-' in the date prefix (e.g. `2024-01-01 10:00:00`).
    if let Some((prefix, _)) = rest.split_once(char::is_whitespace) {
        !prefix.contains('-') && !prefix.is_empty() && prefix.bytes().all(|b| b.is_ascii_digit())
    } else {
        !rest.contains('-')
    }
}

pub(crate) fn format_time_micros(us: i64, fsp: Option<u8>) -> String {
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let total_secs = abs / 1_000_000;
    let frac = (abs % 1_000_000) as u32;
    let h = total_secs / 3600;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    let sign = if neg { "-" } else { "" };
    match fsp {
        Some(0) => format!("{sign}{h:02}:{m:02}:{s:02}"),
        Some(p) if p <= 6 => {
            let div = 10u32.pow(6 - u32::from(p));
            let val = frac / div;
            let w = p as usize;
            format!("{sign}{h:02}:{m:02}:{s:02}.{val:0w$}")
        }
        _ if frac == 0 => format!("{sign}{h:02}:{m:02}:{s:02}"),
        _ => format!("{sign}{h:02}:{m:02}:{s:02}.{frac:06}"),
    }
}

fn days_in_month(year: i32, month: u32) -> u32 {
    let next = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1)
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)
    };
    next.and_then(|d| d.pred_opt()).map_or(28, |d| d.day())
}

fn add_months_clamped(nd: NaiveDate, delta_months: i32) -> DbResult<NaiveDate> {
    let total = nd.year().checked_mul(12).and_then(|y| y.checked_add(nd.month() as i32 - 1))
        .and_then(|m| m.checked_add(delta_months))
        .ok_or_else(|| oor("date overflow"))?;
    let year = total.div_euclid(12);
    let month = (total.rem_euclid(12) + 1) as u32;
    let day = nd.day().min(days_in_month(year, month));
    NaiveDate::from_ymd_opt(year, month, day).ok_or_else(|| oor("date overflow"))
}

/// Parse a MySQL compound interval string into right-aligned component values.
/// `weights` gives the microsecond multiplier for each slot from most-significant to least-significant.
/// When `has_frac_us` is true, the last weight is `1` (microseconds) and a `.` delimiter triggers
/// fractional right-padding to 6 digits (e.g. `'1.5'` -> `1` sec + `500_000` us).
fn parse_compound_micros(raw: &str, weights: &[i128], has_frac_us: bool, unit_name: &str) -> DbResult<i64> {
    let trimmed = raw.trim();
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r.trim_start())
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r.trim_start())
    } else {
        (false, trimmed)
    };
    if rest.is_empty() {
        return Err(typ(format!("invalid {unit_name} interval '{raw}'")));
    }
    fn extract_digits(s: &str) -> Vec<&str> {
        let mut out = Vec::new();
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i].is_ascii_digit() {
                let start = i;
                while i < bytes.len() && bytes[i].is_ascii_digit() {
                    i += 1;
                }
                out.push(&s[start..i]);
            } else {
                i += 1;
            }
        }
        out
    }
    let mut vals: Vec<i128> = vec![0; weights.len()];
    if has_frac_us && let Some((int_part, frac_part)) = rest.split_once('.') {
        if !frac_part.bytes().all(|b| b.is_ascii_digit()) {
            return Err(typ(format!("invalid {unit_name} interval '{raw}'")));
        }
        let mut f = frac_part.chars().take(6).collect::<String>();
        while f.len() < 6 { f.push('0'); }
        let us: i128 = if f.is_empty() {
            0
        } else {
            f.parse().map_err(|_| typ(format!("invalid {unit_name} interval '{raw}'")))?
        };
        vals[weights.len() - 1] = us;
        let int_parts = extract_digits(int_part);
        let int_slots = weights.len() - 1;
        if int_parts.len() > int_slots {
            return Err(typ(format!("invalid {unit_name} interval '{raw}'")));
        }
        let off = int_slots - int_parts.len();
        for (i, p) in int_parts.iter().enumerate() {
            vals[off + i] = p.parse().map_err(|_| typ(format!("invalid {unit_name} interval '{raw}'")))?;
        }
    } else {
        let parts = extract_digits(rest);
        if parts.is_empty() || parts.len() > weights.len() {
            return Err(typ(format!("invalid {unit_name} interval '{raw}'")));
        }
        let off = weights.len() - parts.len();
        for (i, p) in parts.iter().enumerate() {
            let v: i128 = p.parse().map_err(|_| typ(format!("invalid {unit_name} interval '{raw}'")))?;
            vals[off + i] = v;
        }
    }
    let mut total = 0i128;
    for (v, &w) in vals.into_iter().zip(weights.iter()) {
        let term = v.checked_mul(w).ok_or_else(|| oor("interval overflow"))?;
        total = total.checked_add(term).ok_or_else(|| oor("interval overflow"))?;
    }
    if neg {
        total = total.checked_neg().ok_or_else(|| oor("interval overflow"))?;
    }
    i64::try_from(total).map_err(|_| oor("interval overflow"))
}

fn parse_year_month_months(raw: &str) -> DbResult<i32> {
    let (neg, rest) = raw.trim().strip_prefix('-').map_or((false, raw.trim()), |r| (true, r));
    let parts: Vec<&str> = rest.split(['-', ' ', ':']).filter(|p| !p.is_empty()).collect();
    let (y, m) = match parts.as_slice() {
        [y, m] => (
            y.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?,
            m.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?,
        ),
        [m] => (0, m.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?),
        _ => return Err(typ("invalid YEAR_MONTH interval")),
    };
    if y < 0 || m < 0 { return Err(typ("invalid YEAR_MONTH interval")); }
    let tot = y.checked_mul(12).and_then(|x| x.checked_add(m)).ok_or_else(|| oor("interval overflow"))?;
    if neg { tot.checked_neg().ok_or_else(|| oor("interval overflow")) } else { Ok(tot) }
}

/// Evaluates an `INTERVAL` expression into `(months, micros)`.
pub(crate) fn eval_interval(iv: &Interval, row: &[D], scope: &RowScope) -> DbResult<Option<(i32, i64)>> {
    let v = eval_expr(&iv.value, row, scope)?;
    if v.is_null() { return Ok(None); }
    let unit = iv.leading_field.as_ref().ok_or_else(|| sem("INTERVAL missing unit"))?;
    let parse_num = |d: &D| -> DbResult<i64> {
        d.as_i64().ok_or_else(|| typ(format!("invalid INTERVAL value {d:?}")))
    };
    const DAY_W: i128 = 86_400_000_000;
    const HOUR_W: i128 = 3_600_000_000;
    const MIN_W: i128 = 60_000_000;
    const SEC_W: i128 = 1_000_000;
    let (months, micros): (i32, i64) = match (unit, &iv.last_field) {
        (Dtf::Year, Some(Dtf::Month)) => (parse_year_month_months(&d_str(&v))?, 0),
        (Dtf::Day, Some(Dtf::Hour)) => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W], false, "DAY_HOUR")?),
        (Dtf::Day, Some(Dtf::Minute)) => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W], false, "DAY_MINUTE")?),
        (Dtf::Day, Some(Dtf::Second)) => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W, SEC_W], false, "DAY_SECOND")?),
        (Dtf::Day, Some(Dtf::Microsecond)) => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W, SEC_W, 1], true, "DAY_MICROSECOND")?),
        (Dtf::Hour, Some(Dtf::Minute)) => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W], false, "HOUR_MINUTE")?),
        (Dtf::Hour, Some(Dtf::Second)) => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W, SEC_W], false, "HOUR_SECOND")?),
        (Dtf::Hour, Some(Dtf::Microsecond)) => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W, SEC_W, 1], true, "HOUR_MICROSECOND")?),
        (Dtf::Minute, Some(Dtf::Second)) => (0, parse_compound_micros(&d_str(&v), &[MIN_W, SEC_W], false, "MINUTE_SECOND")?),
        (Dtf::Minute, Some(Dtf::Microsecond)) => (0, parse_compound_micros(&d_str(&v), &[MIN_W, SEC_W, 1], true, "MINUTE_MICROSECOND")?),
        (Dtf::Second, Some(Dtf::Microsecond)) => (0, parse_compound_micros(&d_str(&v), &[SEC_W, 1], true, "SECOND_MICROSECOND")?),
        (Dtf::Custom(id), None) => match id.value.to_ascii_uppercase().as_str() {
            "YEAR_MONTH" => (parse_year_month_months(&d_str(&v))?, 0),
            "DAY_HOUR" => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W], false, "DAY_HOUR")?),
            "DAY_MINUTE" => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W], false, "DAY_MINUTE")?),
            "DAY_SECOND" => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W, SEC_W], false, "DAY_SECOND")?),
            "DAY_MICROSECOND" => (0, parse_compound_micros(&d_str(&v), &[DAY_W, HOUR_W, MIN_W, SEC_W, 1], true, "DAY_MICROSECOND")?),
            "HOUR_MINUTE" => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W], false, "HOUR_MINUTE")?),
            "HOUR_SECOND" => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W, SEC_W], false, "HOUR_SECOND")?),
            "HOUR_MICROSECOND" => (0, parse_compound_micros(&d_str(&v), &[HOUR_W, MIN_W, SEC_W, 1], true, "HOUR_MICROSECOND")?),
            "MINUTE_SECOND" => (0, parse_compound_micros(&d_str(&v), &[MIN_W, SEC_W], false, "MINUTE_SECOND")?),
            "MINUTE_MICROSECOND" => (0, parse_compound_micros(&d_str(&v), &[MIN_W, SEC_W, 1], true, "MINUTE_MICROSECOND")?),
            "SECOND_MICROSECOND" => (0, parse_compound_micros(&d_str(&v), &[SEC_W, 1], true, "SECOND_MICROSECOND")?),
            other => return Err(unsup(format!("INTERVAL unit {other} is not supported"))),
        },
        (Dtf::Year | Dtf::Years, None) => {
            let n = parse_num(&v)?;
            let m = i32::try_from(n.checked_mul(12).ok_or_else(|| oor("interval overflow"))?).map_err(|_| oor("interval overflow"))?;
            (m, 0)
        }
        (Dtf::Quarter, None) => {
            let n = parse_num(&v)?;
            let m = i32::try_from(n.checked_mul(3).ok_or_else(|| oor("interval overflow"))?).map_err(|_| oor("interval overflow"))?;
            (m, 0)
        }
        (Dtf::Month | Dtf::Months, None) => (i32::try_from(parse_num(&v)?).map_err(|_| oor("interval overflow"))?, 0),
        (Dtf::Week(_) | Dtf::Weeks, None) => (0, parse_num(&v)?.checked_mul(7 * DAY_US).ok_or_else(|| oor("interval overflow"))?),
        (Dtf::Day | Dtf::Days, None) => (0, parse_num(&v)?.checked_mul(DAY_US).ok_or_else(|| oor("interval overflow"))?),
        (Dtf::Hour | Dtf::Hours, None) => (0, parse_num(&v)?.checked_mul(3_600_000_000).ok_or_else(|| oor("interval overflow"))?),
        (Dtf::Minute | Dtf::Minutes, None) => (0, parse_num(&v)?.checked_mul(60_000_000).ok_or_else(|| oor("interval overflow"))?),
        (Dtf::Second | Dtf::Seconds, None) => {
            if let Some(f) = v.as_f64() && f.fract() != 0.0 {
                let scaled = (f * 1_000_000.0).round();
                if !scaled.is_finite() || scaled < i64::MIN as f64 || scaled >= i64::MAX as f64 {
                    return Err(oor("interval overflow"));
                }
                (0, scaled as i64)
            } else {
                (0, parse_num(&v)?.checked_mul(1_000_000).ok_or_else(|| oor("interval overflow"))?)
            }
        }
        (Dtf::Microsecond | Dtf::Microseconds, None) => (0, parse_num(&v)?),
        (Dtf::Millisecond | Dtf::Milliseconds, None) => (0, parse_num(&v)?.checked_mul(1_000).ok_or_else(|| oor("interval overflow"))?),
        _ => return Err(unsup(format!("INTERVAL unit {unit:?} {:?} is not supported", iv.last_field))),
    };
    Ok(Some((months, micros)))
}

pub(crate) fn add_interval_to_datum(d: &D, months: i32, micros: i64, subtract: bool) -> DbResult<D> {
    if let D::Time(us) = d {
        if months != 0 {
            return Err(sem("cannot add month/year interval to TIME"));
        }
        let u = if subtract { micros.checked_neg().ok_or_else(|| oor("interval overflow"))? } else { micros };
        let final_us = us.checked_add(u).ok_or_else(|| oor("TIME overflow"))?;
        if final_us.unsigned_abs() > MAX_MYSQL_TIME_US as u64 {
            return Err(oor("TIME overflow"));
        }
        return Ok(D::Time(final_us));
    }
    let Some((ndt, is_date_only)) = datum_to_naive_dt(d)? else { return Ok(D::Null); };
    let (m, u) = if subtract { (months.checked_neg().ok_or_else(|| oor("interval overflow"))?, micros.checked_neg().ok_or_else(|| oor("interval overflow"))?) } else { (months, micros) };
    let d1 = if m != 0 { add_months_clamped(ndt.date(), m)? } else { ndt.date() };
    let dt1 = d1.and_time(ndt.time());
    let base_us = dt1.and_utc().timestamp_micros();
    let final_us = base_us.checked_add(u).ok_or_else(|| oor("timestamp overflow"))?;
    let final_dt = DateTime::<Utc>::from_timestamp_micros(final_us).ok_or_else(|| oor("timestamp overflow"))?;
    if is_date_only && u.rem_euclid(DAY_US) == 0 {
        Ok(D::Date(days_since_epoch(final_dt.date_naive())))
    } else {
        Ok(D::Timestamp(final_us))
    }
}

pub(crate) fn eval_extract(field: &Dtf, d: &D) -> DbResult<D> {
    if d.is_null() { return Ok(D::Null); }
    // Allow extracting HOUR/MINUTE/SECOND/MICROSECOND from native TIME values and TIME strings too
    let time_us = match d {
        D::Time(us) => Some(*us),
        D::String(s) if is_time_only_str(s) => Some(parse_time_micros(s)?),
        _ => None,
    };
    if let Some(us) = time_us {
        let abs = us.unsigned_abs();
        let sign = if us < 0 { -1i64 } else { 1i64 };
        let val = match field {
            Dtf::Hour | Dtf::Hours => (abs / 3_600_000_000) as i64 * sign,
            Dtf::Minute | Dtf::Minutes => ((abs % 3_600_000_000) / 60_000_000) as i64 * sign,
            Dtf::Second | Dtf::Seconds => ((abs % 60_000_000) / 1_000_000) as i64 * sign,
            Dtf::Microsecond | Dtf::Microseconds => (abs % 1_000_000) as i64 * sign,
            _ => return Err(unsup(format!("EXTRACT({field} FROM TIME)"))),
        };
        return Ok(D::Int64(val));
    }
    let Some((ndt, _)) = datum_to_naive_dt(d)? else { return Ok(D::Null); };
    let v: i64 = match field {
        Dtf::Year | Dtf::Years => ndt.year() as i64,
        Dtf::Quarter => ((ndt.month() - 1) / 3 + 1) as i64,
        Dtf::Month | Dtf::Months => ndt.month() as i64,
        Dtf::Week(_) | Dtf::Weeks => ndt.iso_week().week() as i64,
        Dtf::Day | Dtf::Days => ndt.day() as i64,
        Dtf::Hour | Dtf::Hours => ndt.hour() as i64,
        Dtf::Minute | Dtf::Minutes => ndt.minute() as i64,
        Dtf::Second | Dtf::Seconds => ndt.second() as i64,
        Dtf::Microsecond | Dtf::Microseconds => (ndt.nanosecond() / 1000) as i64,
        Dtf::Millisecond | Dtf::Milliseconds => (ndt.nanosecond() / 1_000_000) as i64,
        Dtf::DayOfWeek | Dtf::Dow => ndt.weekday().num_days_from_sunday() as i64 + 1,
        Dtf::DayOfYear | Dtf::Doy => ndt.ordinal() as i64,
        Dtf::Epoch => ndt.and_utc().timestamp(),
        _ => return Err(unsup(format!("EXTRACT unit {field:?}"))),
    };
    Ok(D::Int64(v))
}

fn format_dt_result_for_input(input: &D, res: D) -> D {
    if matches!(input, D::String(_))
        && let D::Timestamp(us) = res
        && let Some(dt) = DateTime::<Utc>::from_timestamp_micros(us)
    {
        return D::String(if us.rem_euclid(1_000_000) == 0 {
            dt.format("%Y-%m-%d %H:%M:%S").to_string()
        } else {
            dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
        });
    }
    res
}

/// Evaluates special-syntax functions whose arguments include raw AST nodes (`INTERVAL` or unit keywords).
pub(crate) fn try_eval_special_fn(name: &str, ae: &[&Expr], row: &[D], scope: &RowScope) -> Option<DbResult<D>> {
    match name {
        "DATE_ADD" | "ADDDATE" | "DATE_SUB" | "SUBDATE" => Some((|| {
            if ae.len() != 2 { return Err(sem(format!("{name} requires 2 arguments"))); }
            let base = eval_expr(ae[0], row, scope)?;
            if base.is_null() { return Ok(D::Null); }
            let sub = matches!(name, "DATE_SUB" | "SUBDATE");
            let res = if let Expr::Interval(iv) = ae[1] {
                let Some((m, u)) = eval_interval(iv, row, scope)? else { return Ok(D::Null); };
                add_interval_to_datum(&base, m, u, sub)?
            } else {
                // ADDDATE(d, days) / SUBDATE(d, days)
                let dv = eval_expr(ae[1], row, scope)?;
                if dv.is_null() { return Ok(D::Null); }
                let days = dv.as_i64().ok_or_else(|| typ(format!("{name} second argument must be INTERVAL or integer days")))?;
                let us = days.checked_mul(DAY_US).ok_or_else(|| oor("date overflow"))?;
                add_interval_to_datum(&base, 0, us, sub)?
            };
            Ok(format_dt_result_for_input(&base, res))
        })()),
        "TIMESTAMPDIFF" => Some((|| {
            if ae.len() != 3 { return Err(sem("TIMESTAMPDIFF requires 3 arguments")); }
            let unit = match ae[0] {
                Expr::Identifier(id) => id.value.to_ascii_uppercase(),
                other => other.to_string().trim_matches('`').to_ascii_uppercase(),
            };
            let (d1, d2) = (eval_expr(ae[1], row, scope)?, eval_expr(ae[2], row, scope)?);
            let (Some((dt1, _)), Some((dt2, _))) = (datum_to_naive_dt(&d1)?, datum_to_naive_dt(&d2)?) else { return Ok(D::Null); };
            let diff_us_128 = i128::from(dt2.and_utc().timestamp_micros()) - i128::from(dt1.and_utc().timestamp_micros());
            let res: i64 = match unit.as_str() {
                "MICROSECOND" => i64::try_from(diff_us_128).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "SECOND" => i64::try_from(diff_us_128 / 1_000_000).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "MINUTE" => i64::try_from(diff_us_128 / 60_000_000).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "HOUR" => i64::try_from(diff_us_128 / 3_600_000_000).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "DAY" => i64::try_from(diff_us_128 / i128::from(DAY_US)).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "WEEK" => i64::try_from(diff_us_128 / (7 * i128::from(DAY_US))).map_err(|_| oor("TIMESTAMPDIFF overflow"))?,
                "MONTH" | "QUARTER" | "YEAR" => {
                    let (neg, a, b) = if dt2 >= dt1 { (false, dt1, dt2) } else { (true, dt2, dt1) };
                    let mut months = (i64::from(b.year()) - i64::from(a.year())) * 12 + (i64::from(b.month()) - i64::from(a.month()));
                    if b.day() < a.day() || (b.day() == a.day() && b.time() < a.time()) {
                        months -= 1;
                    }
                    let m = if neg { -months } else { months };
                    match unit.as_str() { "MONTH" => m, "QUARTER" => m / 3, _ => m / 12 }
                }
                _ => return Err(unsup(format!("TIMESTAMPDIFF unit '{unit}'"))),
            };
            Ok(D::Int64(res))
        })()),
        "TIMESTAMPADD" => Some((|| {
            if ae.len() != 3 { return Err(sem("TIMESTAMPADD requires 3 arguments")); }
            let unit = match ae[0] {
                Expr::Identifier(id) => id.value.to_ascii_uppercase(),
                other => other.to_string().trim_matches('`').to_ascii_uppercase(),
            };
            let (iv_d, dt_d) = (eval_expr(ae[1], row, scope)?, eval_expr(ae[2], row, scope)?);
            if iv_d.is_null() || dt_d.is_null() { return Ok(D::Null); }
            let n = iv_d.as_i64().ok_or_else(|| typ("TIMESTAMPADD interval must be integer"))?;
            let unit_norm = unit.strip_prefix("SQL_TSI_").unwrap_or(&unit);
            let (months, micros): (i32, i64) = match unit_norm {
                "MICROSECOND" | "FRAC_SECOND" => (0, n),
                "SECOND" => (0, n.checked_mul(1_000_000).ok_or_else(|| oor("TIMESTAMPADD overflow"))?),
                "MINUTE" => (0, n.checked_mul(60_000_000).ok_or_else(|| oor("TIMESTAMPADD overflow"))?),
                "HOUR" => (0, n.checked_mul(3_600_000_000).ok_or_else(|| oor("TIMESTAMPADD overflow"))?),
                "DAY" => (0, n.checked_mul(DAY_US).ok_or_else(|| oor("TIMESTAMPADD overflow"))?),
                "WEEK" => (0, n.checked_mul(7 * DAY_US).ok_or_else(|| oor("TIMESTAMPADD overflow"))?),
                "MONTH" => (i32::try_from(n).map_err(|_| oor("TIMESTAMPADD overflow"))?, 0),
                "QUARTER" => (i32::try_from(n.checked_mul(3).ok_or_else(|| oor("TIMESTAMPADD overflow"))?).map_err(|_| oor("TIMESTAMPADD overflow"))?, 0),
                "YEAR" => (i32::try_from(n.checked_mul(12).ok_or_else(|| oor("TIMESTAMPADD overflow"))?).map_err(|_| oor("TIMESTAMPADD overflow"))?, 0),
                _ => return Err(unsup(format!("TIMESTAMPADD unit '{unit}'"))),
            };
            let res = add_interval_to_datum(&dt_d, months, micros, false)?;
            Ok(format_dt_result_for_input(&dt_d, res))
        })()),
        "JSON_ARRAY_INSERT" => Some((|| {
            let mut vals = Vec::with_capacity(ae.len());
            for &e in ae { vals.push(eval_expr(e, row, scope)?); }
            eval_json_array_insert(&vals)
        })()),
        "JSON_STORAGE_SIZE" => Some((|| {
            let mut vals = Vec::with_capacity(ae.len());
            for &e in ae { vals.push(eval_expr(e, row, scope)?); }
            eval_json_storage_size(&vals)
        })()),
        "JSON_VALUE" => Some((|| {
            if ae.len() != 2 { return Err(sem("JSON_VALUE requires 2 arguments")); }
            let (doc_d, path_d) = (eval_expr(ae[0], row, scope)?, eval_expr(ae[1], row, scope)?);
            if doc_d.is_null() || path_d.is_null() { return Ok(D::Null); }
            let doc = expr::datum_to_jsonb(&doc_d)?;
            let ps = path_d.as_str().ok_or_else(|| typ("JSON_VALUE path must be a string"))?;
            let path = expr::get_compiled_json_path(ps)?;
            let Some(val) = doc.as_ref().try_extract_path(&path)? else { return Ok(D::Null); };
            if val.as_ref().object_len().is_some() || val.as_ref().array_len().is_some() {
                return Ok(D::Null);
            }
            let d = val.as_ref().to_datum();
            Ok(if d.is_null() { D::Null } else { D::String(val.as_ref().unquote()) })
        })()),
        _ => None,
    }
}

fn week1_start_daynr(year: i32, monday_first: bool, use_4_days: bool) -> Option<i32> {
    let jan1 = NaiveDate::from_ymd_opt(year, 1, 1)?;
    let jan1_daynr = jan1.num_days_from_ce();
    let w1_wd = if monday_first {
        jan1.weekday().num_days_from_monday() as i32
    } else {
        jan1.weekday().num_days_from_sunday() as i32
    };
    let start = if use_4_days {
        if w1_wd <= 3 { jan1_daynr - w1_wd } else { jan1_daynr + (7 - w1_wd) }
    } else if w1_wd == 0 {
        jan1_daynr
    } else {
        jan1_daynr + (7 - w1_wd)
    };
    Some(start)
}

/// Exact MySQL 8.0/8.4 `calc_week(date, mode)` for all 8 modes `0..=7`.
/// Returns `(week_year, week_number)`.
pub(crate) fn calc_week(nd: NaiveDate, mode: u8) -> (i32, u32) {
    let monday_first = (mode & 1) != 0;
    let week_year = (mode & 2) != 0;
    let first_weekday = (mode & 4) != 0;
    let use_4_days = monday_first ^ first_weekday;
    let year = nd.year();
    let daynr = nd.num_days_from_ce();
    let Some(w1_start) = week1_start_daynr(year, monday_first, use_4_days) else {
        return (year, 0);
    };
    if daynr < w1_start {
        if !week_year {
            return (year, 0);
        }
        let prev_year = year - 1;
        if let Some(prev_start) = week1_start_daynr(prev_year, monday_first, use_4_days) {
            return (prev_year, ((daynr - prev_start) / 7 + 1) as u32);
        }
        return (year, 0);
    }
    if week_year
        && let Some(next_start) = week1_start_daynr(year + 1, monday_first, use_4_days)
        && daynr >= next_start
    {
        return (year + 1, 1);
    }
    (year, ((daynr - w1_start) / 7 + 1) as u32)
}

fn day_ordinal_suffix(day: u32) -> &'static str {
    if (11..=13).contains(&(day % 100)) {
        "th"
    } else {
        match day % 10 {
            1 => "st",
            2 => "nd",
            3 => "rd",
            _ => "th",
        }
    }
}

fn format_mysql_datetime(ndt: NaiveDateTime, fmt: &str) -> DbResult<String> {
    chk_len(fmt.len(), "DATE_FORMAT")?;
    let mut out = String::with_capacity(fmt.len().min(4096) + 16);
    let mut cs = fmt.chars();
    let nd = ndt.date();
    while let Some(c) = cs.next() {
        if out.len() > MAX_STR_BYTES {
            return Err(lim(format!("DATE_FORMAT result exceeds max string length ({MAX_STR_BYTES} bytes)")));
        }
        if c != '%' { out.push(c); continue; }
        let Some(spec) = cs.next() else { out.push('%'); break; };
        let h24 = ndt.hour();
        let h12 = match h24 % 12 { 0 => 12, x => x };
        let ampm = if h24 < 12 { "AM" } else { "PM" };
        let wd = ndt.weekday().num_days_from_sunday() as usize;
        let mi = (ndt.month() - 1) as usize;
        match spec {
            'Y' => out.push_str(&format!("{:04}", ndt.year())),
            'y' => out.push_str(&format!("{:02}", ndt.year().rem_euclid(100))),
            'm' => out.push_str(&format!("{:02}", ndt.month())),
            'c' => out.push_str(&ndt.month().to_string()),
            'd' => out.push_str(&format!("{:02}", ndt.day())),
            'e' => out.push_str(&ndt.day().to_string()),
            'D' => out.push_str(&format!("{}{}", ndt.day(), day_ordinal_suffix(ndt.day()))),
            'H' => out.push_str(&format!("{h24:02}")),
            'k' => out.push_str(&h24.to_string()),
            'h' | 'I' => out.push_str(&format!("{h12:02}")),
            'l' => out.push_str(&h12.to_string()),
            'i' => out.push_str(&format!("{:02}", ndt.minute())),
            'S' | 's' => out.push_str(&format!("{:02}", ndt.second())),
            'f' => out.push_str(&format!("{:06}", ndt.nanosecond() / 1000)),
            'p' => out.push_str(ampm),
            'M' => out.push_str(MONTHS[mi]),
            'b' => out.push_str(MONTHS_SHORT[mi]),
            'W' => out.push_str(DAYS[wd]),
            'a' => out.push_str(DAYS_SHORT[wd]),
            'w' => out.push_str(&wd.to_string()),
            'j' => out.push_str(&format!("{:03}", ndt.ordinal())),
            'T' => out.push_str(&format!("{:02}:{:02}:{:02}", h24, ndt.minute(), ndt.second())),
            'r' => out.push_str(&format!("{h12:02}:{:02}:{:02} {ampm}", ndt.minute(), ndt.second())),
            'U' => out.push_str(&format!("{:02}", calc_week(nd, 0).1)),
            'u' => out.push_str(&format!("{:02}", calc_week(nd, 1).1)),
            'V' => out.push_str(&format!("{:02}", calc_week(nd, 2).1)),
            'v' => out.push_str(&format!("{:02}", calc_week(nd, 3).1)),
            'X' => out.push_str(&format!("{:04}", calc_week(nd, 2).0)),
            'x' => out.push_str(&format!("{:04}", calc_week(nd, 3).0)),
            '%' => out.push('%'),
            other => out.push(other),
        }
    }
    chk_len(out.len(), "DATE_FORMAT")?;
    Ok(out)
}

fn format_mysql_time(us: i64, fmt: &str) -> DbResult<String> {
    chk_len(fmt.len(), "TIME_FORMAT")?;
    let neg = us < 0;
    let abs = us.unsigned_abs();
    let total_secs = abs / 1_000_000;
    let frac = (abs % 1_000_000) as u32;
    let h_total = total_secs / 3600;
    let m = (total_secs % 3600) / 60;
    let s = total_secs % 60;
    let h24 = (h_total % 24) as u32;
    let h12 = match h24 % 12 { 0 => 12, x => x };
    let ampm = if h24 < 12 { "AM" } else { "PM" };
    let sign = if neg { "-" } else { "" };
    let mut out = String::with_capacity(fmt.len().min(4096) + 16);
    let mut cs = fmt.chars();
    while let Some(c) = cs.next() {
        if out.len() > MAX_STR_BYTES {
            return Err(lim(format!("TIME_FORMAT result exceeds max string length ({MAX_STR_BYTES} bytes)")));
        }
        if c != '%' { out.push(c); continue; }
        let Some(spec) = cs.next() else { out.push('%'); break; };
        match spec {
            'H' => out.push_str(&format!("{sign}{h_total:02}")),
            'k' => out.push_str(&format!("{sign}{h_total}")),
            'h' | 'I' => out.push_str(&format!("{h12:02}")),
            'l' => out.push_str(&h12.to_string()),
            'i' => out.push_str(&format!("{m:02}")),
            'S' | 's' => out.push_str(&format!("{s:02}")),
            'f' => out.push_str(&format!("{frac:06}")),
            'p' => out.push_str(ampm),
            'T' => out.push_str(&format!("{sign}{h_total:02}:{m:02}:{s:02}")),
            'r' => out.push_str(&format!("{h12:02}:{m:02}:{s:02} {ampm}")),
            'Y' | 'X' | 'x' => out.push_str("0000"),
            'y' | 'm' | 'd' | 'U' | 'u' | 'V' | 'v' => out.push_str("00"),
            'c' | 'e' | 'w' => out.push('0'),
            'j' => out.push_str("000"),
            '%' => out.push('%'),
            other => out.push(other),
        }
    }
    chk_len(out.len(), "TIME_FORMAT")?;
    Ok(out)
}

fn parse_mysql_str_to_date(input: &str, fmt: &str) -> D {
    struct State<'a> {
        s: &'a str,
        pos: usize,
        year: Option<i32>,
        month: Option<u32>,
        day: Option<u32>,
        doy: Option<u32>,
        week_year_sun: Option<i32>,
        week_year_mon: Option<i32>,
        week: Option<(u32, u8)>, // (week_num, mode 0..=3)
        weekday_sun0: Option<u32>, // 0=Sun..6=Sat
        hour: Option<u32>,
        is_12h: bool,
        pm: Option<bool>,
        minute: Option<u32>,
        second: Option<u32>,
        micro: Option<u32>,
        has_date: bool,
        has_time: bool,
    }
    impl<'a> State<'a> {
        fn skip_ws(&mut self) {
            while let Some(c) = self.s[self.pos..].chars().next() {
                if c.is_ascii_whitespace() { self.pos += c.len_utf8(); } else { break; }
            }
        }
        fn take_uint(&mut self, max_digits: usize) -> Option<u32> {
            self.skip_ws();
            let start = self.pos;
            let bytes = self.s.as_bytes();
            let mut end = start;
            while end < bytes.len() && end - start < max_digits && bytes[end].is_ascii_digit() {
                end += 1;
            }
            if end == start { return None; }
            let val = self.s[start..end].parse::<u32>().ok()?;
            self.pos = end;
            Some(val)
        }
        fn take_alpha(&mut self) -> &'a str {
            self.skip_ws();
            let start = self.pos;
            let bytes = self.s.as_bytes();
            let mut end = start;
            while end < bytes.len() && bytes[end].is_ascii_alphabetic() {
                end += 1;
            }
            self.pos = end;
            &self.s[start..end]
        }
        fn take_word_ci(&mut self, words: &[&str]) -> Option<usize> {
            self.skip_ws();
            let rem = &self.s[self.pos..];
            for (idx, w) in words.iter().enumerate() {
                if rem.len() >= w.len() && rem.is_char_boundary(w.len()) && rem[..w.len()].eq_ignore_ascii_case(w) {
                    self.pos += w.len();
                    return Some(idx);
                }
            }
            None
        }
        fn expect_char(&mut self, expected: char) -> bool {
            let Some(c) = self.s[self.pos..].chars().next() else { return false; };
            if c == expected { self.pos += c.len_utf8(); true } else { false }
        }
    }

    let mut st = State {
        s: input.trim(),
        pos: 0,
        year: None,
        month: None,
        day: None,
        doy: None,
        week_year_sun: None,
        week_year_mon: None,
        week: None,
        weekday_sun0: None,
        hour: None,
        is_12h: false,
        pm: None,
        minute: None,
        second: None,
        micro: None,
        has_date: false,
        has_time: false,
    };

    let mut fchars = fmt.chars();
    while let Some(fc) = fchars.next() {
        if fc.is_ascii_whitespace() {
            st.skip_ws();
            continue;
        }
        if fc != '%' {
            st.skip_ws();
            if !st.expect_char(fc) { return D::Null; }
            continue;
        }
        let Some(spec) = fchars.next() else { break; };
        match spec {
            '%' => {
                st.skip_ws();
                if !st.expect_char('%') { return D::Null; }
            }
            'Y' => {
                st.has_date = true;
                let Some(y) = st.take_uint(4) else { return D::Null; };
                st.year = Some(y as i32);
            }
            'y' => {
                st.has_date = true;
                let Some(y) = st.take_uint(2) else { return D::Null; };
                st.year = Some(if y <= 69 { 2000 + y as i32 } else { 1900 + y as i32 });
            }
            'm' | 'c' => {
                st.has_date = true;
                let Some(m) = st.take_uint(2) else { return D::Null; };
                if !(1..=12).contains(&m) { return D::Null; }
                st.month = Some(m);
            }
            'M' => {
                st.has_date = true;
                let Some(mi) = st.take_word_ci(&MONTHS) else { return D::Null; };
                st.month = Some((mi + 1) as u32);
            }
            'b' => {
                st.has_date = true;
                let Some(mi) = st.take_word_ci(&MONTHS_SHORT) else { return D::Null; };
                st.month = Some((mi + 1) as u32);
            }
            'd' | 'e' => {
                st.has_date = true;
                let Some(d) = st.take_uint(2) else { return D::Null; };
                if !(1..=31).contains(&d) { return D::Null; }
                st.day = Some(d);
            }
            'D' => {
                st.has_date = true;
                let Some(d) = st.take_uint(2) else { return D::Null; };
                if !(1..=31).contains(&d) { return D::Null; };
                let suf = st.take_alpha();
                if suf.len() != 2 || !matches!(suf.to_ascii_lowercase().as_str(), "st" | "nd" | "rd" | "th") {
                    return D::Null;
                }
                st.day = Some(d);
            }
            'j' => {
                st.has_date = true;
                let Some(j) = st.take_uint(3) else { return D::Null; };
                if !(1..=366).contains(&j) { return D::Null; }
                st.doy = Some(j);
            }
            'W' => {
                st.has_date = true;
                let Some(wi) = st.take_word_ci(&DAYS) else { return D::Null; };
                st.weekday_sun0 = Some(wi as u32);
            }
            'a' => {
                st.has_date = true;
                let Some(wi) = st.take_word_ci(&DAYS_SHORT) else { return D::Null; };
                st.weekday_sun0 = Some(wi as u32);
            }
            'w' => {
                st.has_date = true;
                let Some(w) = st.take_uint(1) else { return D::Null; };
                if w > 6 { return D::Null; }
                st.weekday_sun0 = Some(w);
            }
            'X' => {
                st.has_date = true;
                let Some(y) = st.take_uint(4) else { return D::Null; };
                st.week_year_sun = Some(y as i32);
            }
            'x' => {
                st.has_date = true;
                let Some(y) = st.take_uint(4) else { return D::Null; };
                st.week_year_mon = Some(y as i32);
            }
            'U' | 'u' | 'V' | 'v' => {
                st.has_date = true;
                let Some(wk) = st.take_uint(2) else { return D::Null; };
                let mode = match spec { 'U' => 0, 'u' => 1, 'V' => 2, _ => 3 };
                let min_wk = if mode >= 2 { 1 } else { 0 };
                if wk < min_wk || wk > 53 { return D::Null; }
                st.week = Some((wk, mode));
            }
            'H' | 'k' => {
                st.has_time = true;
                let Some(h) = st.take_uint(2) else { return D::Null; };
                if h > 23 { return D::Null; }
                st.hour = Some(h);
                st.is_12h = false;
            }
            'h' | 'I' | 'l' => {
                st.has_time = true;
                let Some(h) = st.take_uint(2) else { return D::Null; };
                if !(1..=12).contains(&h) { return D::Null; }
                st.hour = Some(h);
                st.is_12h = true;
            }
            'i' => {
                st.has_time = true;
                let Some(m) = st.take_uint(2) else { return D::Null; };
                if m > 59 { return D::Null; }
                st.minute = Some(m);
            }
            'S' | 's' => {
                st.has_time = true;
                let Some(s) = st.take_uint(2) else { return D::Null; };
                if s > 59 { return D::Null; }
                st.second = Some(s);
            }
            'f' => {
                st.has_time = true;
                st.skip_ws();
                let start = st.pos;
                let bytes = st.s.as_bytes();
                let mut end = start;
                while end < bytes.len() && end - start < 6 && bytes[end].is_ascii_digit() {
                    end += 1;
                }
                if end == start { return D::Null; }
                let mut digits = st.s[start..end].to_string();
                st.pos = end;
                while digits.len() < 6 { digits.push('0'); }
                let Ok(us) = digits.parse::<u32>() else { return D::Null; };
                st.micro = Some(us);
            }
            'p' => {
                st.has_time = true;
                let Some(idx) = st.take_word_ci(&["AM", "PM"]) else { return D::Null; };
                st.pm = Some(idx == 1);
            }
            'T' => {
                st.has_time = true;
                let Some(h) = st.take_uint(2) else { return D::Null; };
                if h > 23 || !st.expect_char(':') { return D::Null; }
                let Some(m) = st.take_uint(2) else { return D::Null; };
                if m > 59 || !st.expect_char(':') { return D::Null; }
                let Some(s) = st.take_uint(2) else { return D::Null; };
                if s > 59 { return D::Null; }
                st.hour = Some(h);
                st.is_12h = false;
                st.minute = Some(m);
                st.second = Some(s);
            }
            'r' => {
                st.has_time = true;
                let Some(h) = st.take_uint(2) else { return D::Null; };
                if !(1..=12).contains(&h) || !st.expect_char(':') { return D::Null; }
                let Some(m) = st.take_uint(2) else { return D::Null; };
                if m > 59 || !st.expect_char(':') { return D::Null; }
                let Some(s) = st.take_uint(2) else { return D::Null; };
                if s > 59 { return D::Null; }
                let Some(idx) = st.take_word_ci(&["AM", "PM"]) else { return D::Null; };
                st.hour = Some(h);
                st.is_12h = true;
                st.pm = Some(idx == 1);
                st.minute = Some(m);
                st.second = Some(s);
            }
            other => {
                st.skip_ws();
                if !st.expect_char(other) { return D::Null; }
            }
        }
    }

    if !st.has_date && !st.has_time {
        return D::Null;
    }

    let resolved_date = if st.has_date {
        let nd_opt = if let (Some(y), Some(m), Some(d)) = (st.year, st.month, st.day) {
            NaiveDate::from_ymd_opt(y, m, d)
        } else if let (Some(y), Some(j)) = (st.year, st.doy) {
            NaiveDate::from_yo_opt(y, j)
        } else if let Some((wk, mode)) = st.week {
            let y_opt = match mode {
                0 | 1 => st.year,
                2 => st.week_year_sun.or(st.year),
                _ => st.week_year_mon.or(st.year),
            };
            y_opt.and_then(|y| {
                let monday_first = (mode & 1) != 0;
                let use_4_days = monday_first ^ ((mode & 4) != 0);
                let w1_start = week1_start_daynr(y, monday_first, use_4_days)?;
                let off_in_week = match st.weekday_sun0 {
                    None => 0i32,
                    Some(wd_sun0) => if monday_first { ((wd_sun0 + 6) % 7) as i32 } else { wd_sun0 as i32 },
                };
                let target_daynr = w1_start + (wk as i32 - 1) * 7 + off_in_week;
                let nd = NaiveDate::from_num_days_from_ce_opt(target_daynr)?;
                let (cy, cw) = calc_week(nd, mode);
                if cy == y && cw == wk { Some(nd) } else { None }
            })
        } else {
            None
        };
        let Some(nd) = nd_opt else { return D::Null; };
        Some(nd)
    } else {
        None
    };

    let resolved_time = if st.has_time {
        let mut h = st.hour.unwrap_or(0);
        if st.is_12h {
            let Some(is_pm) = st.pm else {
                // In MySQL, %h/%I/%l without %p defaults to AM (12 -> 0, 1..11 -> 1..11)
                let h24 = if h == 12 { 0 } else { h };
                let Some(nt) = NaiveTime::from_hms_micro_opt(h24, st.minute.unwrap_or(0), st.second.unwrap_or(0), st.micro.unwrap_or(0)) else {
                    return D::Null;
                };
                return match resolved_date {
                    Some(nd) => D::Timestamp(nd.and_time(nt).and_utc().timestamp_micros()),
                    None => {
                        let us = (nt.num_seconds_from_midnight() as i64) * 1_000_000 + (nt.nanosecond() / 1000) as i64;
                        D::String(format_time_micros(us, None))
                    }
                };
            };
            h = match (h, is_pm) {
                (12, false) => 0,
                (12, true) => 12,
                (x, true) => x + 12,
                (x, false) => x,
            };
        } else if st.pm.is_some() {
            // In MySQL, %p with 24-hour %H is invalid -> NULL
            if st.hour.is_some() { return D::Null; }
        }
        let Some(nt) = NaiveTime::from_hms_micro_opt(h, st.minute.unwrap_or(0), st.second.unwrap_or(0), st.micro.unwrap_or(0)) else {
            return D::Null;
        };
        Some(nt)
    } else {
        None
    };

    match (resolved_date, resolved_time) {
        (Some(nd), Some(nt)) => D::Timestamp(nd.and_time(nt).and_utc().timestamp_micros()),
        (Some(nd), None) => D::Date(days_since_epoch(nd)),
        (None, Some(nt)) => {
            let us = (nt.num_seconds_from_midnight() as i64) * 1_000_000 + (nt.nanosecond() / 1000) as i64;
            D::String(format_time_micros(us, None))
        }
        (None, None) => D::Null,
    }
}

/// Nth weekday of a given month (1-indexed `nth`), e.g. 2nd Sunday of March.
fn nth_weekday_of_month(year: i32, month: u32, weekday: Weekday, nth: u32) -> Option<NaiveDate> {
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let diff = (weekday.num_days_from_monday() as i32 - first.weekday().num_days_from_monday() as i32).rem_euclid(7) as u32;
    let day = 1 + diff + (nth - 1) * 7;
    NaiveDate::from_ymd_opt(year, month, day)
}

/// Last weekday of a given month, e.g. last Sunday of March or October.
fn last_weekday_of_month(year: i32, month: u32, weekday: Weekday) -> Option<NaiveDate> {
    let last = NaiveDate::from_ymd_opt(year, month, days_in_month(year, month))?;
    let diff = (last.weekday().num_days_from_monday() as i32 - weekday.num_days_from_monday() as i32).rem_euclid(7) as u32;
    NaiveDate::from_ymd_opt(year, month, last.day() - diff)
}

#[derive(Clone, Copy)]
enum DstRule {
    None,
    /// US/Canada DST (since 2007): 2nd Sun Mar 02:00 std -> 1st Sun Nov 02:00 dst
    Us,
    /// EU/UK DST: last Sun Mar 01:00 UTC -> last Sun Oct 01:00 UTC
    Eu,
    /// Australia (Sydney/Melbourne): 1st Sun Oct 02:00 std -> 1st Sun Apr 03:00 dst
    Au,
    /// New Zealand (Auckland): last Sun Sep 02:00 std -> 1st Sun Apr 03:00 dst
    Nz,
}

fn is_dst_at_utc(utc_secs: i64, std_offset_secs: i32, rule: DstRule) -> bool {
    let Some(dt_utc) = DateTime::<Utc>::from_timestamp(utc_secs, 0) else { return false; };
    let year = dt_utc.year();
    match rule {
        DstRule::None => false,
        DstRule::Us => {
            let (Some(start_d), Some(end_d)) = (
                nth_weekday_of_month(year, 3, Weekday::Sun, 2),
                nth_weekday_of_month(year, 11, Weekday::Sun, 1),
            ) else { return false; };
            let start_utc = start_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            let end_utc = end_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs + 3600);
            utc_secs >= start_utc && utc_secs < end_utc
        }
        DstRule::Eu => {
            let (Some(start_d), Some(end_d)) = (
                last_weekday_of_month(year, 3, Weekday::Sun),
                last_weekday_of_month(year, 10, Weekday::Sun),
            ) else { return false; };
            let start_utc = start_d.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp();
            let end_utc = end_d.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp();
            utc_secs >= start_utc && utc_secs < end_utc
        }
        DstRule::Au => {
            let (Some(end_d), Some(start_d)) = (
                nth_weekday_of_month(year, 4, Weekday::Sun, 1),
                nth_weekday_of_month(year, 10, Weekday::Sun, 1),
            ) else { return false; };
            let end_utc = end_d.and_hms_opt(3, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs + 3600);
            let start_utc = start_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            utc_secs < end_utc || utc_secs >= start_utc
        }
        DstRule::Nz => {
            let (Some(end_d), Some(start_d)) = (
                nth_weekday_of_month(year, 4, Weekday::Sun, 1),
                last_weekday_of_month(year, 9, Weekday::Sun),
            ) else { return false; };
            let end_utc = end_d.and_hms_opt(3, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs + 3600);
            let start_utc = start_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            utc_secs < end_utc || utc_secs >= start_utc
        }
    }
}

fn lookup_tz_spec(tz: &str) -> Option<(i32, DstRule)> {
    let t = tz.trim();
    if t.is_empty() { return None; }
    // Numeric offset `[+-]HH:MM` (MySQL range -13:59..=+14:00)
    if let Some(first) = t.as_bytes().first().copied() && (first == b'+' || first == b'-') {
        let sign = if first == b'-' { -1i32 } else { 1i32 };
        let (hh_s, mm_s) = t[1..].split_once(':')?;
        if hh_s.is_empty() || hh_s.len() > 2 || mm_s.len() != 2
            || !hh_s.bytes().all(|b| b.is_ascii_digit())
            || !mm_s.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        let hh: i32 = hh_s.parse().ok()?;
        let mm: i32 = mm_s.parse().ok()?;
        if mm > 59 || hh > 14 || (hh == 14 && mm > 0) || (sign < 0 && hh == 14) {
            return None;
        }
        return Some((sign * (hh * 3600 + mm * 60), DstRule::None));
    }
    let up = t.to_ascii_uppercase();
    // POSIX `Etc/GMT+N` / `Etc/GMT-N` (note POSIX inverted sign convention!)
    if let Some(rest) = up.strip_prefix("ETC/GMT") {
        if rest.is_empty() || rest == "+0" || rest == "-0" {
            return Some((0, DstRule::None));
        }
        if let Some(n_s) = rest.strip_prefix('+')
            && let Ok(n) = n_s.parse::<i32>() && (1..=12).contains(&n)
        {
            return Some((-n * 3600, DstRule::None));
        }
        if let Some(n_s) = rest.strip_prefix('-')
            && let Ok(n) = n_s.parse::<i32>() && (1..=14).contains(&n)
        {
            return Some((n * 3600, DstRule::None));
        }
        return None;
    }
    match up.as_str() {
        "UTC" | "GMT" | "Z" | "ETC/UTC" | "ETC/UNIVERSAL" | "UNIVERSAL" | "SYSTEM" => Some((0, DstRule::None)),
        // Asia / Oceania (fixed)
        "ASIA/SHANGHAI" | "ASIA/CHONGQING" | "ASIA/HARBIN" | "ASIA/HONG_KONG" | "ASIA/TAIPEI"
        | "ASIA/SINGAPORE" | "ASIA/KUALA_LUMPUR" | "ASIA/MANILA" | "ASIA/MACAU"
        | "AUSTRALIA/PERTH" | "PRC" | "ROC" | "SGT" | "HKT" => Some((8 * 3600, DstRule::None)),
        "ASIA/TOKYO" | "ASIA/SEOUL" | "JAPAN" | "ROK" | "JST" | "KST" => Some((9 * 3600, DstRule::None)),
        "ASIA/KOLKATA" | "ASIA/CALCUTTA" | "IST" => Some((5 * 3600 + 1800, DstRule::None)),
        "ASIA/DUBAI" | "ASIA/MUSCAT" => Some((4 * 3600, DstRule::None)),
        "ASIA/BANGKOK" | "ASIA/JAKARTA" | "ASIA/HO_CHI_MINH" | "ASIA/SAIGON" => Some((7 * 3600, DstRule::None)),
        "ASIA/KARACHI" => Some((5 * 3600, DstRule::None)),
        "ASIA/DHAKA" => Some((6 * 3600, DstRule::None)),
        "ASIA/RIYADH" | "EUROPE/MOSCOW" | "EUROPE/ISTANBUL" | "ASIA/ISTANBUL" => Some((3 * 3600, DstRule::None)),
        "PACIFIC/HONOLULU" | "US/HAWAII" => Some((-10 * 3600, DstRule::None)),
        "AMERICA/PHOENIX" => Some((-7 * 3600, DstRule::None)),
        "AMERICA/SAO_PAULO" | "AMERICA/ARGENTINA/BUENOS_AIRES" => Some((-3 * 3600, DstRule::None)),
        // US / Canada (DST-aware)
        "AMERICA/NEW_YORK" | "AMERICA/TORONTO" | "AMERICA/DETROIT" | "US/EASTERN" => Some((-5 * 3600, DstRule::Us)),
        "AMERICA/CHICAGO" | "AMERICA/WINNIPEG" | "US/CENTRAL" => Some((-6 * 3600, DstRule::Us)),
        "AMERICA/DENVER" | "AMERICA/EDMONTON" | "US/MOUNTAIN" => Some((-7 * 3600, DstRule::Us)),
        "AMERICA/LOS_ANGELES" | "AMERICA/VANCOUVER" | "US/PACIFIC" => Some((-8 * 3600, DstRule::Us)),
        "AMERICA/ANCHORAGE" | "US/ALASKA" => Some((-9 * 3600, DstRule::Us)),
        // Fixed US abbreviations
        "EST" => Some((-5 * 3600, DstRule::None)),
        "EDT" => Some((-4 * 3600, DstRule::None)),
        "MST" => Some((-7 * 3600, DstRule::None)),
        "MDT" => Some((-6 * 3600, DstRule::None)),
        "PST" => Some((-8 * 3600, DstRule::None)),
        "PDT" => Some((-7 * 3600, DstRule::None)),
        // Europe / UK (DST-aware)
        "EUROPE/LONDON" | "EUROPE/DUBLIN" | "EUROPE/LISBON" | "GB" => Some((0, DstRule::Eu)),
        "EUROPE/PARIS" | "EUROPE/BERLIN" | "EUROPE/AMSTERDAM" | "EUROPE/MADRID"
        | "EUROPE/ROME" | "EUROPE/ZURICH" | "EUROPE/BRUSSELS" | "EUROPE/VIENNA"
        | "EUROPE/WARSAW" | "EUROPE/STOCKHOLM" | "EUROPE/PRAGUE" | "EUROPE/OSLO"
        | "EUROPE/COPENHAGEN" | "CET" => Some((3600, DstRule::Eu)),
        "EUROPE/ATHENS" | "EUROPE/HELSINKI" | "EUROPE/BUCHAREST" | "EUROPE/SOFIA" | "EET" => Some((2 * 3600, DstRule::Eu)),
        // Australia / NZ (DST-aware)
        "AUSTRALIA/SYDNEY" | "AUSTRALIA/MELBOURNE" | "AUSTRALIA/CANBERRA" => Some((10 * 3600, DstRule::Au)),
        "AUSTRALIA/BRISBANE" => Some((10 * 3600, DstRule::None)),
        "PACIFIC/AUCKLAND" => Some((12 * 3600, DstRule::Nz)),
        _ => None,
    }
}

/// Parses a MySQL timezone specification (`±HH:MM`, `UTC`, `SYSTEM`, or common IANA timezone)
/// into its UTC offset in seconds (optionally evaluating DST at `at_utc_secs`).
pub(crate) fn parse_tz_offset_secs(tz: &str, at_utc_secs: Option<i64>) -> Option<i32> {
    let (std_off, rule) = lookup_tz_spec(tz)?;
    let dst = match (rule, at_utc_secs) {
        (DstRule::None, _) => 0,
        (_, Some(ts)) => if is_dst_at_utc(ts, std_off, rule) { 3600 } else { 0 },
        (_, None) => if is_dst_at_utc(stmt_micros().div_euclid(1_000_000), std_off, rule) { 3600 } else { 0 },
    };
    Some(std_off + dst)
}

fn local_dt_to_utc_us(ndt: NaiveDateTime, from_tz: &str) -> Option<i64> {
    let (std_off, rule) = lookup_tz_spec(from_tz)?;
    let naive_us = ndt.and_utc().timestamp_micros();
    let naive_s = naive_us.div_euclid(1_000_000);
    // Estimate UTC assuming standard offset, then refine if DST applies at that instant.
    let cand_std = naive_s - i64::from(std_off);
    let eff_off = if !matches!(rule, DstRule::None) && is_dst_at_utc(cand_std, std_off, rule) {
        // Double-check against DST-shifted instant
        let cand_dst = naive_s - i64::from(std_off + 3600);
        if is_dst_at_utc(cand_dst, std_off, rule) { std_off + 3600 } else { std_off }
    } else {
        std_off
    };
    naive_us.checked_sub(i64::from(eff_off) * 1_000_000)
}

/// Timezone-aware `UNIX_TIMESTAMP([dt])` using `TimeZoneSpec` (supports fixed offsets & IANA DST).
pub(crate) fn eval_unix_timestamp_tz_spec(arg: Option<&D>, tz: &simpledb_common::TimeZoneSpec) -> DbResult<D> {
    let Some(v) = arg else {
        return Ok(D::Int64(stmt_micros().div_euclid(1_000_000)));
    };
    if v.is_null() {
        return Ok(D::Null);
    }
    let Some((ndt, _)) = datum_to_naive_dt(v)? else {
        return Ok(D::Null);
    };
    let local_us = ndt.and_utc().timestamp_micros();
    let utc_us = tz.local_to_utc_micros(local_us);
    if utc_us.rem_euclid(1_000_000) == 0 {
        Ok(D::Int64(utc_us.div_euclid(1_000_000)))
    } else {
        let dec = Decimal::try_from_i128_with_scale(i128::from(utc_us), 6)
            .map_err(|_| oor("UNIX_TIMESTAMP overflow"))?
            .normalize();
        Ok(D::Decimal(dec))
    }
}

/// Timezone-aware `UNIX_TIMESTAMP([dt])` preserving fractional seconds as `Decimal` when non-zero
/// and `Int64` when whole seconds.
#[allow(dead_code)]
pub(crate) fn eval_unix_timestamp_tz(arg: Option<&D>, tz_offset_secs: i32) -> DbResult<D> {
    let Some(v) = arg else {
        return Ok(D::Int64(stmt_micros().div_euclid(1_000_000)));
    };
    if v.is_null() {
        return Ok(D::Null);
    }
    let Some((ndt, _)) = datum_to_naive_dt(v)? else {
        return Ok(D::Null);
    };
    let tz_us = i64::from(tz_offset_secs)
        .checked_mul(1_000_000)
        .ok_or_else(|| oor("UNIX_TIMESTAMP overflow"))?;
    let utc_us = ndt
        .and_utc()
        .timestamp_micros()
        .checked_sub(tz_us)
        .ok_or_else(|| oor("UNIX_TIMESTAMP overflow"))?;
    if utc_us.rem_euclid(1_000_000) == 0 {
        Ok(D::Int64(utc_us.div_euclid(1_000_000)))
    } else {
        let dec = Decimal::try_from_i128_with_scale(i128::from(utc_us), 6)
            .map_err(|_| oor("UNIX_TIMESTAMP overflow"))?
            .normalize();
        Ok(D::Decimal(dec))
    }
}

/// UTC `UNIX_TIMESTAMP([dt])` helper preserving fractional seconds.
#[allow(dead_code)]
pub(crate) fn eval_unix_timestamp(arg: Option<&D>) -> DbResult<D> {
    eval_unix_timestamp_tz(arg, 0)
}

/// Timezone-aware `FROM_UNIXTIME(unix_timestamp [, format])` using `TimeZoneSpec` (supports fixed offsets & IANA DST).
pub(crate) fn eval_from_unixtime_tz_spec(args: &[D], tz: &simpledb_common::TimeZoneSpec) -> DbResult<D> {
    if args.is_empty() {
        return Err(sem("FROM_UNIXTIME requires at least 1 argument(s)"));
    }
    if args[0].is_null() || args.get(1).is_some_and(D::is_null) {
        return Ok(D::Null);
    }
    const MAX_UNIX_SECS: i64 = 253_402_300_799;
    let us: i64 = match &args[0] {
        D::Int64(s) => {
            if *s < 0 || *s > MAX_UNIX_SECS { return Ok(D::Null); }
            *s * 1_000_000
        }
        D::UInt64(s) => {
            if *s > MAX_UNIX_SECS as u64 { return Ok(D::Null); }
            (*s as i64) * 1_000_000
        }
        D::Decimal(dec) => {
            let scaled = (*dec * Decimal::from(1_000_000)).round();
            let Some(u) = scaled.to_i64() else { return Ok(D::Null); };
            if u < 0 || u > MAX_UNIX_SECS * 1_000_000 + 999_999 { return Ok(D::Null); }
            u
        }
        other => {
            let secs_f = other.as_f64().ok_or_else(|| typ("FROM_UNIXTIME expects numeric timestamp"))?;
            if !secs_f.is_finite() || secs_f < 0.0 || secs_f > 253_402_300_799.999_999 {
                return Ok(D::Null);
            }
            (secs_f * 1_000_000.0).round() as i64
        }
    };
    let local_us = tz.utc_to_local_micros(us);
    let dt = DateTime::<Utc>::from_timestamp_micros(local_us).ok_or_else(|| oor("FROM_UNIXTIME out of range"))?;
    if let Some(fmt) = args.get(1) {
        Ok(D::String(format_mysql_datetime(dt.naive_utc(), &d_str(fmt))?))
    } else {
        Ok(D::Timestamp(local_us))
    }
}

/// Timezone-aware `FROM_UNIXTIME(unix_timestamp [, format])` preserving exact microsecond precision.
#[allow(dead_code)]
pub(crate) fn eval_from_unixtime_tz(args: &[D], tz_offset_secs: i32) -> DbResult<D> {
    if args.is_empty() {
        return Err(sem("FROM_UNIXTIME requires at least 1 argument(s)"));
    }
    if args[0].is_null() || args.get(1).is_some_and(D::is_null) {
        return Ok(D::Null);
    }
    const MAX_UNIX_SECS: i64 = 253_402_300_799;
    let us: i64 = match &args[0] {
        D::Int64(s) => {
            if *s < 0 || *s > MAX_UNIX_SECS { return Ok(D::Null); }
            *s * 1_000_000
        }
        D::UInt64(s) => {
            if *s > MAX_UNIX_SECS as u64 { return Ok(D::Null); }
            (*s as i64) * 1_000_000
        }
        D::Decimal(dec) => {
            let scaled = (*dec * Decimal::from(1_000_000)).round();
            let Some(u) = scaled.to_i64() else { return Ok(D::Null); };
            if u < 0 || u > MAX_UNIX_SECS * 1_000_000 + 999_999 { return Ok(D::Null); }
            u
        }
        other => {
            let secs_f = other.as_f64().ok_or_else(|| typ("FROM_UNIXTIME expects numeric timestamp"))?;
            if !secs_f.is_finite() || secs_f < 0.0 || secs_f > 253_402_300_799.999_999 {
                return Ok(D::Null);
            }
            (secs_f * 1_000_000.0).round() as i64
        }
    };
    let tz_us = i64::from(tz_offset_secs)
        .checked_mul(1_000_000)
        .ok_or_else(|| oor("FROM_UNIXTIME out of range"))?;
    let local_us = us.checked_add(tz_us).ok_or_else(|| oor("FROM_UNIXTIME out of range"))?;
    let dt = DateTime::<Utc>::from_timestamp_micros(local_us).ok_or_else(|| oor("FROM_UNIXTIME out of range"))?;
    if let Some(fmt) = args.get(1) {
        Ok(D::String(format_mysql_datetime(dt.naive_utc(), &d_str(fmt))?))
    } else {
        Ok(D::Timestamp(local_us))
    }
}

fn compile_mysql_regex(pat: &str, match_type: Option<&str>, default_ci: bool) -> DbResult<std::sync::Arc<regex::Regex>> {
    use std::sync::{Arc, OnceLock};
    if pat.len() > MAX_REGEX_PAT_BYTES {
        return Err(lim(format!("REGEXP pattern exceeds max length ({MAX_REGEX_PAT_BYTES} bytes)")));
    }
    let mut ci = default_ci;
    let mut multi = false;
    let mut dotall = false;
    if let Some(mt) = match_type {
        for ch in mt.chars() {
            match ch {
                'c' => ci = false,
                'i' => ci = true,
                'm' => multi = true,
                'n' => dotall = true,
                'u' => {}
                _ => return Err(sem(format!("invalid REGEXP match_type flag '{ch}'"))),
            }
        }
    }
    let mut p = String::with_capacity(pat.len() + 8);
    if ci || multi || dotall {
        p.push_str("(?");
        if ci { p.push('i'); }
        if multi { p.push('m'); }
        if dotall { p.push('s'); }
        p.push(')');
    }
    p.push_str(pat);
    const MAX_CACHED_REGEX_PAT_BYTES: usize = 8 << 10;
    if p.len() <= MAX_CACHED_REGEX_PAT_BYTES {
        static CACHE: OnceLock<moka::sync::Cache<String, Arc<regex::Regex>>> = OnceLock::new();
        let cache = CACHE.get_or_init(|| moka::sync::Cache::new(256));
        if let Some(hit) = cache.get(&p) {
            return Ok(hit);
        }
        let re = Arc::new(
            regex::RegexBuilder::new(&p).size_limit(2 << 20).dfa_size_limit(2 << 20).build()
                .map_err(|e| sem(format!("invalid regular expression: {e}")))?,
        );
        cache.insert(p, re.clone());
        return Ok(re);
    }
    Ok(Arc::new(
        regex::RegexBuilder::new(&p).size_limit(2 << 20).dfa_size_limit(2 << 20).build()
            .map_err(|e| sem(format!("invalid regular expression: {e}")))?,
    ))
}

/// Translates MySQL 8.0/8.4 `REGEXP_REPLACE` backreferences (`\0`..`\9`, `\\`) into Rust regex
/// replacement syntax (`${0}`..`${9}`, `\`) while escaping literal `$` as `$$`.
fn translate_mysql_regex_repl(repl: &str) -> String {
    let mut out = String::with_capacity(repl.len());
    let mut chars = repl.chars();
    while let Some(c) = chars.next() {
        match c {
            '$' => out.push_str("$$"),
            '\\' => match chars.next() {
                Some('\\') => out.push('\\'),
                Some(d @ '0'..='9') => {
                    out.push_str("${");
                    out.push(d);
                    out.push('}');
                }
                Some('$') => {
                    out.push('\\');
                    out.push_str("$$");
                }
                Some(other) => {
                    out.push('\\');
                    out.push(other);
                }
                None => out.push('\\'),
            },
            other => out.push(other),
        }
    }
    out
}

fn expand_regex_repl_bounded(
    caps: &regex::Captures<'_>,
    repl: &str,
    out: &mut String,
    fn_name: &str,
) -> DbResult<()> {
    let bytes = repl.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let Some(rel) = bytes[i..].iter().position(|&b| b == b'$') else {
            let chunk = &repl[i..];
            chk_len(out.len().saturating_add(chunk.len()), fn_name)?;
            out.push_str(chunk);
            break;
        };
        if rel > 0 {
            let chunk = &repl[i..i + rel];
            chk_len(out.len().saturating_add(chunk.len()), fn_name)?;
            out.push_str(chunk);
            i += rel;
        }
        let next = i + 1;
        if next >= bytes.len() {
            chk_len(out.len().saturating_add(1), fn_name)?;
            out.push('$');
            break;
        }
        if bytes[next] == b'$' {
            chk_len(out.len().saturating_add(1), fn_name)?;
            out.push('$');
            i = next + 1;
            continue;
        }
        let (cap_ref, end_idx) = if bytes[next] == b'{' {
            if let Some(close_rel) = bytes[next + 1..].iter().position(|&b| b == b'}') {
                let name = &repl[next + 1..next + 1 + close_rel];
                if !name.is_empty() {
                    (Some(name), next + 2 + close_rel)
                } else {
                    (None, next)
                }
            } else {
                (None, next)
            }
        } else {
            let mut end = next;
            while end < bytes.len() && (bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_') {
                end += 1;
            }
            if end > next {
                (Some(&repl[next..end]), end)
            } else {
                (None, next)
            }
        };
        if let Some(name) = cap_ref {
            let matched = if let Ok(num) = name.parse::<usize>() {
                caps.get(num)
            } else {
                caps.name(name)
            };
            if let Some(m) = matched {
                let s = m.as_str();
                chk_len(out.len().saturating_add(s.len()), fn_name)?;
                out.push_str(s);
            }
            i = end_idx;
        } else {
            chk_len(out.len().saturating_add(1), fn_name)?;
            out.push('$');
            i = next;
        }
    }
    Ok(())
}

fn md5_hex(data: &[u8]) -> String {
    const S: [u32; 64] = [
        7,12,17,22,7,12,17,22,7,12,17,22,7,12,17,22,
        5,9,14,20,5,9,14,20,5,9,14,20,5,9,14,20,
        4,11,16,23,4,11,16,23,4,11,16,23,4,11,16,23,
        6,10,15,21,6,10,15,21,6,10,15,21,6,10,15,21,
    ];
    const K: [u32; 64] = [
        0xd76aa478,0xe8c7b756,0x242070db,0xc1bdceee,0xf57c0faf,0x4787c62a,0xa8304613,0xfd469501,
        0x698098d8,0x8b44f7af,0xffff5bb1,0x895cd7be,0x6b901122,0xfd987193,0xa679438e,0x49b40821,
        0xf61e2562,0xc040b340,0x265e5a51,0xe9b6c7aa,0xd62f105d,0x02441453,0xd8a1e681,0xe7d3fbc8,
        0x21e1cde6,0xc33707d6,0xf4d50d87,0x455a14ed,0xa9e3e905,0xfcefa3f8,0x676f02d9,0x8d2a4c8a,
        0xfffa3942,0x8771f681,0x6d9d6122,0xfde5380c,0xa4beea44,0x4bdecfa9,0xf6bb4b60,0xbebfbc70,
        0x289b7ec6,0xeaa127fa,0xd4ef3085,0x04881d05,0xd9d4d039,0xe6db99e5,0x1fa27cf8,0xc4ac5665,
        0xf4292244,0x432aff97,0xab9423a7,0xfc93a039,0x655b59c3,0x8f0ccc92,0xffeff47d,0x85845dd1,
        0x6fa87e4f,0xfe2ce6e0,0xa3014314,0x4e0811a1,0xf7537e82,0xbd3af235,0x2ad7d2bb,0xeb86d391,
    ];
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 { msg.push(0); }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let (mut a0, mut b0, mut c0, mut d0) = (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    for chunk in msg.as_chunks::<64>().0 {
        let mut m = [0u32; 16];
        for i in 0..16 { m[i] = u32::from_le_bytes(chunk[4*i..4*i+4].try_into().unwrap()); }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i {
                0..=15 => ((b & c) | ((!b) & d), i),
                16..=31 => ((d & b) | ((!d) & c), (5 * i + 1) % 16),
                32..=47 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | (!d)), (7 * i) % 16),
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(a.wrapping_add(f).wrapping_add(K[i]).wrapping_add(m[g]).rotate_left(S[i]));
            a = tmp;
        }
        a0 = a0.wrapping_add(a); b0 = b0.wrapping_add(b); c0 = c0.wrapping_add(c); d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    hex::encode(out)
}

fn sha1_hex(data: &[u8]) -> String {
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 { msg.push(0); }
    msg.extend_from_slice(&bit_len.to_be_bytes());
    let mut h: [u32; 5] = [0x67452301, 0xEFCDAB89, 0x98BADCFE, 0x10325476, 0xC3D2E1F0];
    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 { w[i] = u32::from_be_bytes(chunk[4*i..4*i+4].try_into().unwrap()); }
        for i in 16..80 { w[i] = (w[i-3] ^ w[i-8] ^ w[i-14] ^ w[i-16]).rotate_left(1); }
        let (mut a, mut b, mut c, mut d, mut e) = (h[0], h[1], h[2], h[3], h[4]);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A827999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1BBCDCu32),
                _ => (b ^ c ^ d, 0xCA62C1D6u32),
            };
            let temp = a.rotate_left(5).wrapping_add(f).wrapping_add(e).wrapping_add(k).wrapping_add(wi);
            e = d; d = c; c = b.rotate_left(30); b = a; a = temp;
        }
        h[0] = h[0].wrapping_add(a); h[1] = h[1].wrapping_add(b); h[2] = h[2].wrapping_add(c);
        h[3] = h[3].wrapping_add(d); h[4] = h[4].wrapping_add(e);
    }
    let mut out = [0u8; 20];
    for (i, &v) in h.iter().enumerate() { out[4*i..4*i+4].copy_from_slice(&v.to_be_bytes()); }
    hex::encode(out)
}

fn json_merge_preserve_val(a: Jv, b: Jv, depth: usize, nodes: &mut usize) -> DbResult<Jv> {
    if depth > MAX_JSON_MERGE_DEPTH {
        return Err(lim(format!("JSON_MERGE_PRESERVE exceeds max nesting depth ({MAX_JSON_MERGE_DEPTH})")));
    }
    *nodes += 1;
    if *nodes > MAX_JSON_MERGE_NODES {
        return Err(lim(format!("JSON_MERGE_PRESERVE exceeds max node budget ({MAX_JSON_MERGE_NODES})")));
    }
    match (a, b) {
        (Jv::Object(mut ma), Jv::Object(mb)) => {
            for (k, vb) in mb {
                if let Some(va) = ma.remove(&k) {
                    ma.insert(k, json_merge_preserve_val(va, vb, depth + 1, nodes)?);
                } else {
                    *nodes += 1;
                    if *nodes > MAX_JSON_MERGE_NODES {
                        return Err(lim(format!("JSON_MERGE_PRESERVE exceeds max node budget ({MAX_JSON_MERGE_NODES})")));
                    }
                    ma.insert(k, vb);
                }
            }
            Ok(Jv::Object(ma))
        }
        (Jv::Array(mut aa), Jv::Array(ab)) => {
            *nodes += ab.len();
            if *nodes > MAX_JSON_MERGE_NODES {
                return Err(lim(format!("JSON_MERGE_PRESERVE exceeds max node budget ({MAX_JSON_MERGE_NODES})")));
            }
            aa.extend(ab);
            Ok(Jv::Array(aa))
        }
        (Jv::Array(mut aa), other) => { aa.push(other); Ok(Jv::Array(aa)) }
        (other, Jv::Array(mut ab)) => { ab.insert(0, other); Ok(Jv::Array(ab)) }
        (va, vb) => Ok(Jv::Array(vec![va, vb])),
    }
}

// ===== Pure-Rust FIPS-197 AES-128 (ECB & CBC + PKCS#7, MySQL key XOR-fold) =====
const AES_SBOX: [u8; 256] = [
    0x63,0x7c,0x77,0x7b,0xf2,0x6b,0x6f,0xc5,0x30,0x01,0x67,0x2b,0xfe,0xd7,0xab,0x76,
    0xca,0x82,0xc9,0x7d,0xfa,0x59,0x47,0xf0,0xad,0xd4,0xa2,0xaf,0x9c,0xa4,0x72,0xc0,
    0xb7,0xfd,0x93,0x26,0x36,0x3f,0xf7,0xcc,0x34,0xa5,0xe5,0xf1,0x71,0xd8,0x31,0x15,
    0x04,0xc7,0x23,0xc3,0x18,0x96,0x05,0x9a,0x07,0x12,0x80,0xe2,0xeb,0x27,0xb2,0x75,
    0x09,0x83,0x2c,0x1a,0x1b,0x6e,0x5a,0xa0,0x52,0x3b,0xd6,0xb3,0x29,0xe3,0x2f,0x84,
    0x53,0xd1,0x00,0xed,0x20,0xfc,0xb1,0x5b,0x6a,0xcb,0xbe,0x39,0x4a,0x4c,0x58,0xcf,
    0xd0,0xef,0xaa,0xfb,0x43,0x4d,0x33,0x85,0x45,0xf9,0x02,0x7f,0x50,0x3c,0x9f,0xa8,
    0x51,0xa3,0x40,0x8f,0x92,0x9d,0x38,0xf5,0xbc,0xb6,0xda,0x21,0x10,0xff,0xf3,0xd2,
    0xcd,0x0c,0x13,0xec,0x5f,0x97,0x44,0x17,0xc4,0xa7,0x7e,0x3d,0x64,0x5d,0x19,0x73,
    0x60,0x81,0x4f,0xdc,0x22,0x2a,0x90,0x88,0x46,0xee,0xb8,0x14,0xde,0x5e,0x0b,0xdb,
    0xe0,0x32,0x3a,0x0a,0x49,0x06,0x24,0x5c,0xc2,0xd3,0xac,0x62,0x91,0x95,0xe4,0x79,
    0xe7,0xc8,0x37,0x6d,0x8d,0xd5,0x4e,0xa9,0x6c,0x56,0xf4,0xea,0x65,0x7a,0xae,0x08,
    0xba,0x78,0x25,0x2e,0x1c,0xa6,0xb4,0xc6,0xe8,0xdd,0x74,0x1f,0x4b,0xbd,0x8b,0x8a,
    0x70,0x3e,0xb5,0x66,0x48,0x03,0xf6,0x0e,0x61,0x35,0x57,0xb9,0x86,0xc1,0x1d,0x9e,
    0xe1,0xf8,0x98,0x11,0x69,0xd9,0x8e,0x94,0x9b,0x1e,0x87,0xe9,0xce,0x55,0x28,0xdf,
    0x8c,0xa1,0x89,0x0d,0xbf,0xe6,0x42,0x68,0x41,0x99,0x2d,0x0f,0xb0,0x54,0xbb,0x16,
];

const fn build_aes_inv_sbox() -> [u8; 256] {
    let mut inv = [0u8; 256];
    let mut i = 0usize;
    while i < 256 {
        inv[AES_SBOX[i] as usize] = i as u8;
        i += 1;
    }
    inv
}
const AES_INV_SBOX: [u8; 256] = build_aes_inv_sbox();
const AES_RCON: [u8; 10] = [0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80, 0x1b, 0x36];

#[inline]
fn gf_xtime(x: u8) -> u8 {
    (x << 1) ^ (if (x & 0x80) != 0 { 0x1b } else { 0 })
}

#[inline]
fn gf_mul(mut a: u8, mut b: u8) -> u8 {
    let mut res = 0u8;
    for _ in 0..8 {
        if (b & 1) != 0 { res ^= a; }
        a = gf_xtime(a);
        b >>= 1;
    }
    res
}

fn mysql_aes128_key(key: &[u8]) -> [u8; 16] {
    let mut out = [0u8; 16];
    for (i, &b) in key.iter().enumerate() {
        out[i % 16] ^= b;
    }
    out
}

fn aes128_expand_key(key: &[u8; 16]) -> [[u8; 16]; 11] {
    let mut w = [[0u8; 4]; 44];
    for i in 0..4 {
        w[i] = [key[4 * i], key[4 * i + 1], key[4 * i + 2], key[4 * i + 3]];
    }
    for i in 4..44 {
        let mut t = w[i - 1];
        if i % 4 == 0 {
            t = [
                AES_SBOX[t[1] as usize] ^ AES_RCON[i / 4 - 1],
                AES_SBOX[t[2] as usize],
                AES_SBOX[t[3] as usize],
                AES_SBOX[t[0] as usize],
            ];
        }
        for j in 0..4 {
            w[i][j] = w[i - 4][j] ^ t[j];
        }
    }
    let mut rks = [[0u8; 16]; 11];
    for r in 0..11 {
        for c in 0..4 {
            rks[r][4 * c..4 * c + 4].copy_from_slice(&w[4 * r + c]);
        }
    }
    rks
}

fn aes128_encrypt_block(block: &[u8; 16], rks: &[[u8; 16]; 11]) -> [u8; 16] {
    let mut s = *block;
    for i in 0..16 { s[i] ^= rks[0][i]; }
    for round in 1..=10 {
        // SubBytes
        for b in &mut s { *b = AES_SBOX[*b as usize]; }
        // ShiftRows (column-major state)
        let t = s;
        s[1] = t[5]; s[5] = t[9]; s[9] = t[13]; s[13] = t[1];
        s[2] = t[10]; s[6] = t[14]; s[10] = t[2]; s[14] = t[6];
        s[3] = t[15]; s[7] = t[3]; s[11] = t[7]; s[15] = t[11];
        // MixColumns (skip on final round)
        if round < 10 {
            for c in 0..4 {
                let i = 4 * c;
                let (a0, a1, a2, a3) = (s[i], s[i + 1], s[i + 2], s[i + 3]);
                let x = a0 ^ a1 ^ a2 ^ a3;
                s[i] = a0 ^ x ^ gf_xtime(a0 ^ a1);
                s[i + 1] = a1 ^ x ^ gf_xtime(a1 ^ a2);
                s[i + 2] = a2 ^ x ^ gf_xtime(a2 ^ a3);
                s[i + 3] = a3 ^ x ^ gf_xtime(a3 ^ a0);
            }
        }
        // AddRoundKey
        for i in 0..16 { s[i] ^= rks[round][i]; }
    }
    s
}

fn aes128_decrypt_block(block: &[u8; 16], rks: &[[u8; 16]; 11]) -> [u8; 16] {
    let mut s = *block;
    for i in 0..16 { s[i] ^= rks[10][i]; }
    for round in (0..10).rev() {
        // InvShiftRows
        let t = s;
        s[1] = t[13]; s[5] = t[1]; s[9] = t[5]; s[13] = t[9];
        s[2] = t[10]; s[6] = t[14]; s[10] = t[2]; s[14] = t[6];
        s[3] = t[7]; s[7] = t[11]; s[11] = t[15]; s[15] = t[3];
        // InvSubBytes
        for b in &mut s { *b = AES_INV_SBOX[*b as usize]; }
        // AddRoundKey
        for i in 0..16 { s[i] ^= rks[round][i]; }
        // InvMixColumns (skip after round 0)
        if round > 0 {
            for c in 0..4 {
                let i = 4 * c;
                let (a0, a1, a2, a3) = (s[i], s[i + 1], s[i + 2], s[i + 3]);
                s[i] = gf_mul(a0, 14) ^ gf_mul(a1, 11) ^ gf_mul(a2, 13) ^ gf_mul(a3, 9);
                s[i + 1] = gf_mul(a0, 9) ^ gf_mul(a1, 14) ^ gf_mul(a2, 11) ^ gf_mul(a3, 13);
                s[i + 2] = gf_mul(a0, 13) ^ gf_mul(a1, 9) ^ gf_mul(a2, 14) ^ gf_mul(a3, 11);
                s[i + 3] = gf_mul(a0, 11) ^ gf_mul(a1, 13) ^ gf_mul(a2, 9) ^ gf_mul(a3, 14);
            }
        }
    }
    s
}

fn aes128_encrypt_mysql(plaintext: &[u8], key: &[u8], iv: Option<&[u8; 16]>) -> Vec<u8> {
    let k = mysql_aes128_key(key);
    let rks = aes128_expand_key(&k);
    let pad = 16 - (plaintext.len() % 16);
    let total = plaintext.len() + pad;
    let mut padded = Vec::with_capacity(total);
    padded.extend_from_slice(plaintext);
    padded.resize(total, pad as u8);
    let mut out = Vec::with_capacity(total);
    let mut prev = iv.copied().unwrap_or([0u8; 16]);
    for chunk in padded.as_chunks::<16>().0 {
        let mut blk = *chunk;
        if iv.is_some() {
            for i in 0..16 { blk[i] ^= prev[i]; }
        }
        let ct = aes128_encrypt_block(&blk, &rks);
        if iv.is_some() { prev = ct; }
        out.extend_from_slice(&ct);
    }
    out
}

fn aes128_decrypt_mysql(ciphertext: &[u8], key: &[u8], iv: Option<&[u8; 16]>) -> Option<Vec<u8>> {
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(16) {
        return None;
    }
    let k = mysql_aes128_key(key);
    let rks = aes128_expand_key(&k);
    let mut plain = Vec::with_capacity(ciphertext.len());
    let mut prev = iv.copied().unwrap_or([0u8; 16]);
    for chunk in ciphertext.as_chunks::<16>().0 {
        let mut dec = aes128_decrypt_block(chunk, &rks);
        if iv.is_some() {
            for i in 0..16 { dec[i] ^= prev[i]; }
            prev = *chunk;
        }
        plain.extend_from_slice(&dec);
    }
    let pad = *plain.last()? as usize;
    if pad == 0 || pad > 16 || pad > plain.len() {
        return None;
    }
    if !plain[plain.len() - pad..].iter().all(|&b| b == pad as u8) {
        return None;
    }
    plain.truncate(plain.len() - pad);
    Some(plain)
}

fn datum_as_raw_bytes<'a>(d: &'a D, owned: &'a mut String) -> &'a [u8] {
    match d {
        D::Bytes(b) => b.as_ref(),
        _ => {
            *owned = d_str(d);
            owned.as_bytes()
        }
    }
}

/// Strictly validates and parses MySQL UUID formats:
/// - `aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee` (36 chars)
/// - `{aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee}` (38 chars)
/// - `aaaaaaaabbbbccccddddeeeeeeeeeeee` (32 hex chars)
fn parse_mysql_uuid(s: &str) -> Option<uuid::Uuid> {
    let b = s.as_bytes();
    let ok_shape = match b.len() {
        32 => b.iter().all(u8::is_ascii_hexdigit),
        36 => b[8] == b'-' && b[13] == b'-' && b[18] == b'-' && b[23] == b'-',
        38 => b[0] == b'{' && b[37] == b'}' && b[9] == b'-' && b[14] == b'-' && b[19] == b'-' && b[24] == b'-',
        _ => false,
    };
    if !ok_shape { return None; }
    uuid::Uuid::parse_str(s).ok()
}

fn datum_to_u64_mysql(d: &D) -> DbResult<u64> {
    match d {
        D::UInt64(u) => Ok(*u),
        D::Int64(i) => Ok(*i as u64),
        D::Bool(b) => Ok(u64::from(*b)),
        D::Decimal(dec) => {
            let t = dec.trunc();
            t.to_u64().or_else(|| t.to_i64().map(|x| x as u64))
                .ok_or_else(|| oor("numeric value out of 64-bit integer range"))
        }
        D::WideDecimal(w) => {
            use bigdecimal::ToPrimitive as _;
            let t = w.with_scale(0);
            t.to_u64().or_else(|| t.to_i64().map(|x| x as u64))
                .ok_or_else(|| oor("numeric value out of 64-bit integer range"))
        }
        D::Float64(f) => {
            if !f.is_finite() { return Err(oor("non-finite float")); }
            Ok(f.trunc() as i64 as u64)
        }
        D::String(s) => {
            let t = s.trim();
            if let Ok(u) = t.parse::<u64>() { return Ok(u); }
            if let Ok(i) = t.parse::<i64>() { return Ok(i as u64); }
            if let Ok(f) = t.parse::<f64>() && f.is_finite() { return Ok(f.trunc() as i64 as u64); }
            Ok(0)
        }
        _ => d.as_i64().map(|x| x as u64).ok_or_else(|| typ("expected integer value")),
    }
}

fn eval_format_fn(args: &[D]) -> DbResult<D> {
    if args.len() < 2 { return Err(sem("FORMAT requires at least 2 argument(s)")); }
    if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
    let d_raw = args[1].as_i64().ok_or_else(|| typ("FORMAT decimal places must be integer"))?;
    let dp = d_raw.clamp(0, 30);
    let bd: BigDecimal = match &args[0] {
        D::Int64(i) => BigDecimal::from(*i),
        D::UInt64(u) => BigDecimal::from(*u),
        D::Bool(b) => BigDecimal::from(i64::from(*b)),
        D::Decimal(dec) => dec.to_string().parse().unwrap_or_default(),
        D::WideDecimal(w) => (**w).clone(),
        D::Float64(f) => {
            if !f.is_finite() { return Err(oor("FORMAT non-finite number")); }
            BigDecimal::try_from(*f).unwrap_or_default()
        }
        other => other.as_big_decimal()
            .or_else(|| other.as_f64().filter(|f| f.is_finite()).and_then(|f| BigDecimal::try_from(f).ok()))
            .unwrap_or_default(),
    };
    let locale = args.get(2).filter(|a| !a.is_null()).map(d_str);
    let (thousands_sep, dec_point) = match locale.as_deref().map(str::trim) {
        Some(l) if matches!(
            l.to_ascii_lowercase().as_str(),
            "de_de" | "es_es" | "it_it" | "nl_nl" | "pt_br" | "pt_pt" | "tr_tr" | "da_dk" | "el_gr" | "vi_vn" | "id_id"
        ) => (".", ","),
        Some(l) if matches!(
            l.to_ascii_lowercase().as_str(),
            "fr_fr" | "ru_ru" | "pl_pl" | "sv_se" | "fi_fi" | "cs_cz" | "uk_ua"
        ) => (" ", ","),
        Some(l) if matches!(l.to_ascii_lowercase().as_str(), "de_ch" | "fr_ch") => ("'", "."),
        _ => (",", "."),
    };
    let rounded = bd.with_scale_round(dp, RoundingMode::HalfUp);
    let plain = rounded.to_plain_string();
    let (neg, unsigned) = match plain.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, plain.as_str()),
    };
    let (int_part, frac_part) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let is_zero = int_part.bytes().all(|b| b == b'0') && frac_part.bytes().all(|b| b == b'0');
    let mut grouped = String::with_capacity(int_part.len() + int_part.len() / 3 + 4);
    if neg && !is_zero { grouped.push('-'); }
    let ib = int_part.as_bytes();
    for (idx, &ch) in ib.iter().enumerate() {
        let rem = ib.len() - idx;
        if idx > 0 && rem.is_multiple_of(3) {
            grouped.push_str(thousands_sep);
        }
        grouped.push(ch as char);
    }
    if dp > 0 {
        grouped.push_str(dec_point);
        grouped.push_str(frac_part);
        for _ in frac_part.len()..(dp as usize) {
            grouped.push('0');
        }
    }
    chk_len(grouped.len(), "FORMAT")?;
    Ok(D::String(grouped))
}

fn eval_conv_fn(args: &[D]) -> DbResult<D> {
    if args.len() < 3 { return Err(sem("CONV requires 3 arguments")); }
    if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
    let from_base = args[1].as_i64().ok_or_else(|| typ("CONV from_base must be integer"))?;
    let to_base = args[2].as_i64().ok_or_else(|| typ("CONV to_base must be integer"))?;
    let fb_abs = from_base.unsigned_abs();
    let tb_abs = to_base.unsigned_abs();
    if !(2..=36).contains(&fb_abs) || !(2..=36).contains(&tb_abs) {
        return Ok(D::Null);
    }
    let fb = fb_abs as u32;
    let tb = tb_abs as u32;
    let s = d_str(&args[0]);
    let trimmed = s.trim();
    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    let mut acc: u64 = 0;
    let mut overflow = false;
    for ch in rest.chars() {
        let Some(digit) = ch.to_digit(fb) else { break; };
        match acc.checked_mul(u64::from(fb)).and_then(|x| x.checked_add(u64::from(digit))) {
            Some(next) => acc = next,
            None => { overflow = true; break; }
        }
    }
    let val: u64 = if overflow {
        if neg { i64::MIN as u64 } else { u64::MAX }
    } else if neg {
        (acc as i64).wrapping_neg() as u64
    } else {
        acc
    };
    const DIGITS: &[u8; 36] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
    let (out_neg, mut mag) = if to_base < 0 {
        let signed = val as i64;
        (signed < 0, signed.unsigned_abs())
    } else {
        (false, val)
    };
    if mag == 0 {
        return Ok(D::String("0".into()));
    }
    let mut buf = Vec::with_capacity(65);
    while mag > 0 {
        buf.push(DIGITS[(mag % u64::from(tb)) as usize]);
        mag /= u64::from(tb);
    }
    if out_neg { buf.push(b'-'); }
    buf.reverse();
    Ok(D::String(String::from_utf8(buf).unwrap()))
}

fn parse_inet_aton(s: &str) -> Option<u32> {
    if s.is_empty() || s.bytes().any(|b| !(b.is_ascii_digit() || b == b'.')) {
        return None;
    }
    let parts: Vec<&str> = s.split('.').collect();
    if parts.is_empty() || parts.len() > 4 || parts.iter().any(|p| p.is_empty()) {
        return None;
    }
    let nums: Option<Vec<u64>> = parts.iter().map(|p| p.parse::<u64>().ok()).collect();
    let nums = nums?;
    match nums.as_slice() {
        [a] if *a <= 0xFFFF_FFFF => Some(*a as u32),
        [a, b] if *a <= 255 && *b <= 0x00FF_FFFF => Some(((*a << 24) | *b) as u32),
        [a, b, c] if *a <= 255 && *b <= 255 && *c <= 0xFFFF => Some(((*a << 24) | (*b << 16) | *c) as u32),
        [a, b, c, d] if *a <= 255 && *b <= 255 && *c <= 255 && *d <= 255 => {
            Some(((*a << 24) | (*b << 16) | (*c << 8) | *d) as u32)
        }
        _ => None,
    }
}

fn datum_to_serde_json_val(d: &D) -> Jv {
    match d {
        D::Null => Jv::Null,
        D::Bool(b) => Jv::Bool(*b),
        D::Int64(i) => Jv::from(*i),
        D::UInt64(u) => Jv::from(*u),
        D::Float64(f) => serde_json::Number::from_f64(*f).map_or(Jv::Null, Jv::Number),
        D::Decimal(dec) => dec.to_f64().and_then(serde_json::Number::from_f64).map_or_else(|| Jv::String(dec.to_string()), Jv::Number),
        D::WideDecimal(w) => {
            use bigdecimal::ToPrimitive as _;
            w.to_f64().and_then(serde_json::Number::from_f64).map_or_else(|| Jv::String(w.to_plain_string()), Jv::Number)
        }
        D::String(s) | D::Enum(_, s) => Jv::String(s.clone()),
        D::Jsonb(j) => j.as_ref().to_serde_value(),
        other => Jv::String(d_str(other)),
    }
}

/// Evaluates MySQL 8.0/8.4 `JSON_ARRAY_INSERT(json_doc, path, val [, path, val] ...)`.
pub(crate) fn eval_json_array_insert(args: &[D]) -> DbResult<D> {
    if args.len() < 3 || !(args.len() - 1).is_multiple_of(2) {
        return Err(sem("JSON_ARRAY_INSERT requires (doc, path, val, ...)"));
    }
    if args[0].is_null() { return Ok(D::Null); }
    for pair in args[1..].as_chunks::<2>().0 {
        if pair[0].is_null() { return Ok(D::Null); }
    }
    let mut doc = expr::datum_to_jsonb(&args[0])?.as_ref().to_serde_value();
    for [path_d, val_d] in args[1..].as_chunks::<2>().0 {
        let ps = path_d.as_str().ok_or_else(|| typ("JSON_ARRAY_INSERT path must be a string"))?;
        let path = expr::get_compiled_json_path(ps)?;
        if path.has_wildcard {
            return Err(DbError::InvalidJson(format!("wildcards disallowed in JSON_ARRAY_INSERT: {ps}")));
        }
        let Some((last, parent_segs)) = path.segments.split_last() else {
            return Err(DbError::InvalidJson("A path expression is not a path to a cell in an array".into()));
        };
        if !matches!(last, PathSegment::Index(_) | PathSegment::LastIndex(_)) {
            return Err(DbError::InvalidJson("A path expression is not a path to a cell in an array".into()));
        }
        let mut cur: Option<&mut Jv> = Some(&mut doc);
        for seg in parent_segs {
            cur = match (seg, cur) {
                (PathSegment::Field(k), Some(Jv::Object(map))) => map.get_mut(k),
                (PathSegment::Index(idx), Some(Jv::Array(arr))) => arr.get_mut(*idx),
                (PathSegment::LastIndex(off), Some(Jv::Array(arr))) => {
                    arr.len().checked_sub(1 + *off).and_then(|pos| arr.get_mut(pos))
                }
                _ => None,
            };
            if cur.is_none() { break; }
        }
        if let Some(Jv::Array(arr)) = cur {
            let insert_pos = match last {
                PathSegment::Index(idx) => (*idx).min(arr.len()),
                PathSegment::LastIndex(off) => {
                    if arr.is_empty() { 0 } else { arr.len().saturating_sub(1 + *off) }
                }
                _ => unreachable!(),
            };
            arr.insert(insert_pos, datum_to_serde_json_val(val_d));
        }
    }
    let jb = Jsonb::try_from_serde_value(&doc)?;
    chk_len(jb.as_bytes().len(), "JSON_ARRAY_INSERT")?;
    Ok(D::Jsonb(jb))
}

/// Evaluates MySQL 8.0/8.4 `JSON_STORAGE_SIZE(json_val)`.
pub(crate) fn eval_json_storage_size(args: &[D]) -> DbResult<D> {
    if args.len() != 1 {
        return Err(sem("JSON_STORAGE_SIZE requires 1 argument"));
    }
    if args[0].is_null() { return Ok(D::Null); }
    let jb = expr::datum_to_jsonb(&args[0])?;
    Ok(D::Int64(jb.as_bytes().len() as i64))
}

/// Alias entry point for Wave 2 `expr.rs` dispatch.
#[allow(dead_code)]
pub(crate) fn eval_mysql_func(n: &str, args: &[D], ae: &[&Expr], scope: &RowScope) -> DbResult<D> {
    eval_extended_fn(n, args, ae, scope)
}

pub(crate) fn eval_extended_fn(n: &str, args: &[D], ae: &[&Expr], scope: &RowScope) -> DbResult<D> {
    let req = |min: usize| -> DbResult<()> {
        if args.len() < min { Err(sem(format!("{n} requires at least {min} argument(s)"))) } else { Ok(()) }
    };
    let unary_dt = |f: fn(NaiveDateTime) -> D| -> DbResult<D> {
        req(1)?;
        let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
        Ok(f(ndt))
    };
    match n {
        // ===== Date & Time =====
        "CURDATE" | "CURRENT_DATE" | "UTC_DATE" => {
            let us = if n == "UTC_DATE" {
                stmt_micros()
            } else {
                crate::session::time_zone().utc_to_local_micros(stmt_micros())
            };
            let dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| oor("timestamp overflow"))?;
            Ok(D::Date(days_since_epoch(dt.date_naive())))
        }
        "CURTIME" | "CURRENT_TIME" | "UTC_TIME" => {
            let p = match args { [] => 0u8, [D::Int64(x @ 0..=6)] => *x as u8, _ => return Err(sem(format!("{n} precision must be 0..6"))) };
            let us = if n == "UTC_TIME" {
                stmt_micros()
            } else {
                crate::session::time_zone().utc_to_local_micros(stmt_micros())
            };
            let dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| oor("timestamp overflow"))?;
            let t = dt.time();
            let t_us = (t.num_seconds_from_midnight() as i64) * 1_000_000 + (t.nanosecond() / 1000) as i64;
            Ok(D::String(format_time_micros(t_us, Some(p))))
        }
        "LOCALTIME" | "LOCALTIMESTAMP" => {
            let p = match args { [] => 0u32, [D::Int64(x @ 0..=6)] => *x as u32, _ => return Err(sem(format!("{n} precision must be 0..6"))) };
            let u = 10_i64.pow(6 - p);
            let local_us = crate::session::time_zone().utc_to_local_micros(stmt_micros());
            Ok(D::Timestamp(local_us / u * u))
        }
        "SYSDATE" => {
            let p = match args { [] => 0u32, [D::Int64(x @ 0..=6)] => *x as u32, _ => return Err(sem("SYSDATE precision must be 0..6")) };
            let u = 10_i64.pow(6 - p);
            let local_us = crate::session::time_zone().utc_to_local_micros(Utc::now().timestamp_micros());
            Ok(D::Timestamp(local_us / u * u))
        }
        "UNIX_TIMESTAMP" => eval_unix_timestamp_tz_spec(args.first(), &crate::session::time_zone()),
        "FROM_UNIXTIME" => eval_from_unixtime_tz_spec(args, &crate::session::time_zone()),
        "DATE_FORMAT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            Ok(D::String(format_mysql_datetime(ndt, &d_str(&args[1]))?))
        }
        "STR_TO_DATE" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let (s, fmt) = (d_str(&args[0]), d_str(&args[1]));
            Ok(parse_mysql_str_to_date(&s, &fmt))
        }
        "TIME_FORMAT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let us = match &args[0] {
                D::Time(us) => *us,
                D::String(s) if is_time_only_str(s) => parse_time_micros(s)?,
                other => {
                    let Some((ndt, _)) = datum_to_naive_dt(other)? else { return Ok(D::Null); };
                    (ndt.time().num_seconds_from_midnight() as i64) * 1_000_000 + (ndt.nanosecond() / 1000) as i64
                }
            };
            Ok(D::String(format_mysql_time(us, &d_str(&args[1]))?))
        }
        "CONVERT_TZ" => {
            req(3)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
            let Ok(Some((ndt, _))) = datum_to_naive_dt(&args[0]) else { return Ok(D::Null); };
            let (from_tz, to_tz) = (d_str(&args[1]), d_str(&args[2]));
            let Some(utc_us) = local_dt_to_utc_us(ndt, &from_tz) else { return Ok(D::Null); };
            let Some(to_off) = parse_tz_offset_secs(&to_tz, Some(utc_us.div_euclid(1_000_000))) else { return Ok(D::Null); };
            let Some(dst_us) = utc_us.checked_add(i64::from(to_off) * 1_000_000) else { return Ok(D::Null); };
            if DateTime::<Utc>::from_timestamp_micros(dst_us).is_none() { return Ok(D::Null); }
            Ok(format_dt_result_for_input(&args[0], D::Timestamp(dst_us)))
        }
        "TO_DAYS" => unary_dt(|ndt| D::Int64(i64::from(ndt.date().num_days_from_ce()) + CE_TO_MYSQL_DAYS_OFFSET)),
        "FROM_DAYS" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let n = args[0].as_i64().ok_or_else(|| typ("FROM_DAYS expects integer"))?;
            let ce = n - CE_TO_MYSQL_DAYS_OFFSET;
            if ce < 1 || ce > 3_652_059 { return Ok(D::Null); }
            let Some(nd) = NaiveDate::from_num_days_from_ce_opt(ce as i32) else { return Ok(D::Null); };
            Ok(D::Date(days_since_epoch(nd)))
        }
        "TO_SECONDS" => unary_dt(|ndt| {
            let days = i64::from(ndt.date().num_days_from_ce()) + CE_TO_MYSQL_DAYS_OFFSET;
            D::Int64(days * 86_400 + i64::from(ndt.time().num_seconds_from_midnight()))
        }),
        "ADDTIME" | "SUBTIME" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let delta = match &args[1] {
                D::Time(us) => *us,
                other => parse_time_micros(&d_str(other))?,
            };
            let signed = if n == "SUBTIME" { -delta } else { delta };
            if let D::Time(t1) = &args[0] {
                let res = t1.checked_add(signed).ok_or_else(|| oor(format!("{n} overflow")))?;
                let clamped = res.clamp(-MAX_MYSQL_TIME_US, MAX_MYSQL_TIME_US);
                return Ok(D::Time(clamped));
            }
            if let D::String(s1) = &args[0] && is_time_only_str(s1) {
                let t1 = parse_time_micros(s1)?;
                let res = t1.checked_add(signed).ok_or_else(|| oor(format!("{n} overflow")))?;
                let clamped = res.clamp(-MAX_MYSQL_TIME_US, MAX_MYSQL_TIME_US);
                return Ok(D::String(format_time_micros(clamped, None)));
            }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let final_us = ndt.and_utc().timestamp_micros()
                .checked_add(signed)
                .ok_or_else(|| oor(format!("{n} overflow")))?;
            DateTime::<Utc>::from_timestamp_micros(final_us).ok_or_else(|| oor(format!("{n} overflow")))?;
            Ok(format_dt_result_for_input(&args[0], D::Timestamp(final_us)))
        }
        "TIMEDIFF" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let t0 = match &args[0] {
                D::Time(us) => Some(*us),
                D::String(s) if is_time_only_str(s) => Some(parse_time_micros(s)?),
                _ => None,
            };
            let t1 = match &args[1] {
                D::Time(us) => Some(*us),
                D::String(s) if is_time_only_str(s) => Some(parse_time_micros(s)?),
                _ => None,
            };
            if t0.is_some() != t1.is_some() { return Ok(D::Null); }
            let diff: i128 = if let (Some(u0), Some(u1)) = (t0, t1) {
                i128::from(u0) - i128::from(u1)
            } else {
                let (Some((dt0, _)), Some((dt1, _))) = (datum_to_naive_dt(&args[0])?, datum_to_naive_dt(&args[1])?) else {
                    return Ok(D::Null);
                };
                i128::from(dt0.and_utc().timestamp_micros()) - i128::from(dt1.and_utc().timestamp_micros())
            };
            let clamped = diff.clamp(-i128::from(MAX_MYSQL_TIME_US), i128::from(MAX_MYSQL_TIME_US)) as i64;
            if matches!((&args[0], &args[1]), (D::Time(_), _) | (_, D::Time(_))) {
                Ok(D::Time(clamped))
            } else {
                Ok(D::String(format_time_micros(clamped, None)))
            }
        }
        "TIMESTAMP" => {
            req(1)?;
            if args[0].is_null() || args.get(1).is_some_and(D::is_null) { return Ok(D::Null); }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let mut us = ndt.and_utc().timestamp_micros();
            if let Some(t_arg) = args.get(1) {
                let add_us = match t_arg {
                    D::Time(t) => *t,
                    other => parse_time_micros(&d_str(other))?,
                };
                us = us.checked_add(add_us).ok_or_else(|| oor("TIMESTAMP overflow"))?;
            }
            DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| oor("TIMESTAMP overflow"))?;
            Ok(D::Timestamp(us))
        }
        "DATEDIFF" => {
            req(2)?;
            let (Some((dt1, _)), Some((dt2, _))) = (datum_to_naive_dt(&args[0])?, datum_to_naive_dt(&args[1])?) else { return Ok(D::Null); };
            Ok(D::Int64(i64::from(days_since_epoch(dt1.date())) - i64::from(days_since_epoch(dt2.date()))))
        }
        "DATE" => unary_dt(|ndt| D::Date(days_since_epoch(ndt.date()))),
        "TIME" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            if let D::Time(us) = &args[0] {
                return Ok(D::Time(*us));
            }
            if let D::String(s) = &args[0] && is_time_only_str(s) {
                let us = parse_time_micros(s)?;
                return Ok(D::String(format_time_micros(us, None)));
            }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let t = ndt.time();
            let us = (t.num_seconds_from_midnight() as i64) * 1_000_000 + (t.nanosecond() / 1000) as i64;
            Ok(D::String(format_time_micros(us, None)))
        }
        "YEAR" => unary_dt(|ndt| D::Int64(ndt.year() as i64)),
        "QUARTER" => unary_dt(|ndt| D::Int64(((ndt.month() - 1) / 3 + 1) as i64)),
        "MONTH" => unary_dt(|ndt| D::Int64(ndt.month() as i64)),
        "MONTHNAME" => unary_dt(|ndt| D::String(MONTHS[(ndt.month() - 1) as usize].into())),
        "DAY" | "DAYOFMONTH" => unary_dt(|ndt| D::Int64(ndt.day() as i64)),
        "DAYNAME" => unary_dt(|ndt| D::String(DAYS[ndt.weekday().num_days_from_sunday() as usize].into())),
        "DAYOFWEEK" => unary_dt(|ndt| D::Int64(ndt.weekday().num_days_from_sunday() as i64 + 1)),
        "DAYOFYEAR" => unary_dt(|ndt| D::Int64(ndt.ordinal() as i64)),
        "WEEKDAY" => unary_dt(|ndt| D::Int64(ndt.weekday().num_days_from_monday() as i64)),
        "WEEK" => {
            req(1)?;
            if args[0].is_null() || args.get(1).is_some_and(D::is_null) { return Ok(D::Null); }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let mode = args.get(1).and_then(D::as_i64).unwrap_or(0).rem_euclid(8) as u8;
            Ok(D::Int64(i64::from(calc_week(ndt.date(), mode).1)))
        }
        "YEARWEEK" => {
            req(1)?;
            if args[0].is_null() || args.get(1).is_some_and(D::is_null) { return Ok(D::Null); }
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let mode = (args.get(1).and_then(D::as_i64).unwrap_or(0).rem_euclid(8) as u8) | 2;
            let (wy, wk) = calc_week(ndt.date(), mode);
            Ok(D::Int64(i64::from(wy) * 100 + i64::from(wk)))
        }
        "WEEKOFYEAR" => unary_dt(|ndt| D::Int64(i64::from(calc_week(ndt.date(), 3).1))),
        "MAKEDATE" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let year = args[0].as_i64().ok_or_else(|| typ("MAKEDATE year must be integer"))?;
            let doy = args[1].as_i64().ok_or_else(|| typ("MAKEDATE dayofyear must be integer"))?;
            if !(0..=9999).contains(&year) || doy <= 0 { return Ok(D::Null); }
            let Some(jan1) = NaiveDate::from_ymd_opt(year as i32, 1, 1) else { return Ok(D::Null); };
            let Some(nd) = jan1.checked_add_signed(ChronoDuration::days(doy - 1)) else { return Ok(D::Null); };
            if nd.year() > 9999 { return Ok(D::Null); }
            Ok(D::Date(days_since_epoch(nd)))
        }
        "MAKETIME" => {
            req(3)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
            let h = args[0].as_i64().ok_or_else(|| typ("MAKETIME hour must be integer"))?;
            let m = args[1].as_i64().ok_or_else(|| typ("MAKETIME minute must be integer"))?;
            if !(0..60).contains(&m) { return Ok(D::Null); }
            let sec_us: i64 = match &args[2] {
                D::Int64(s) => {
                    if !(0..60).contains(s) { return Ok(D::Null); }
                    *s * 1_000_000
                }
                D::UInt64(s) => {
                    if *s >= 60 { return Ok(D::Null); }
                    (*s as i64) * 1_000_000
                }
                D::Decimal(dec) => {
                    if dec.is_sign_negative() || *dec >= Decimal::from(60) { return Ok(D::Null); }
                    (*dec * Decimal::from(1_000_000)).round().to_i64().unwrap_or(0)
                }
                other => {
                    let s = other.as_f64().ok_or_else(|| typ("MAKETIME second must be numeric"))?;
                    if !s.is_finite() || !(0.0..60.0).contains(&s) { return Ok(D::Null); }
                    (s * 1_000_000.0).round() as i64
                }
            };
            if sec_us >= 60_000_000 { return Ok(D::Null); }
            let neg = h < 0;
            let abs_h = i128::from(h.unsigned_abs());
            let total = (abs_h * 3600 + i128::from(m) * 60) * 1_000_000 + i128::from(sec_us);
            let clamped = total.min(i128::from(MAX_MYSQL_TIME_US)) as i64;
            Ok(D::String(format_time_micros(if neg { -clamped } else { clamped }, None)))
        }
        "HOUR" | "MINUTE" | "SECOND" | "MICROSECOND" => {
            req(1)?;
            let f = match n {
                "HOUR" => Dtf::Hour, "MINUTE" => Dtf::Minute, "SECOND" => Dtf::Second, _ => Dtf::Microsecond,
            };
            eval_extract(&f, &args[0])
        }
        "LAST_DAY" => unary_dt(|ndt| {
            let dim = days_in_month(ndt.year(), ndt.month());
            let ld = NaiveDate::from_ymd_opt(ndt.year(), ndt.month(), dim).unwrap();
            D::Date(days_since_epoch(ld))
        }),
        "TIME_TO_SEC" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let us = match &args[0] {
                D::Time(us) => *us,
                D::String(s) if is_time_only_str(s) => parse_time_micros(s)?,
                other => {
                    let Some((ndt, _)) = datum_to_naive_dt(other)? else { return Ok(D::Null); };
                    (ndt.time().num_seconds_from_midnight() as i64) * 1_000_000
                }
            };
            Ok(D::Int64(us / 1_000_000))
        }
        "SEC_TO_TIME" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = args[0].as_f64().ok_or_else(|| typ("SEC_TO_TIME expects numeric"))?;
            if !s.is_finite() || s.abs() > 3_020_399.0 {
                return Err(oor("SEC_TO_TIME out of range"));
            }
            let us = (s * 1_000_000.0).round() as i64;
            if us.unsigned_abs() > MAX_MYSQL_TIME_US as u64 {
                return Err(oor("SEC_TO_TIME out of range"));
            }
            Ok(D::String(format_time_micros(us, None)))
        }

        // ===== String =====
        "REPLACE" => {
            req(3)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
            let (s, from, to) = (d_str(&args[0]), d_str(&args[1]), d_str(&args[2]));
            if from.is_empty() { return Ok(D::String(s)); }
            if to.len() > from.len() {
                let cnt = s.matches(&from).count();
                chk_len(s.len().saturating_add(cnt.saturating_mul(to.len() - from.len())), n)?;
            }
            Ok(D::String(s.replace(&from, &to)))
        }
        "LEFT" | "RIGHT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let s = d_str(&args[0]);
            let len = args[1].as_i64().ok_or_else(|| typ(format!("{n} length must be integer")))?;
            if len <= 0 { return Ok(D::String(String::new())); }
            let len = len as usize;
            let out: String = if n == "LEFT" {
                s.chars().take(len).collect()
            } else {
                let cs: Vec<char> = s.chars().collect();
                cs[cs.len().saturating_sub(len)..].iter().collect()
            };
            Ok(D::String(out))
        }
        "LTRIM" => { req(1)?; Ok(if args[0].is_null() { D::Null } else { D::String(d_str(&args[0]).trim_start_matches(' ').into()) }) }
        "RTRIM" => { req(1)?; Ok(if args[0].is_null() { D::Null } else { D::String(d_str(&args[0]).trim_end_matches(' ').into()) }) }
        "LPAD" | "RPAD" => {
            req(3)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
            let (s, pad) = (d_str(&args[0]), d_str(&args[2]));
            let target = args[1].as_i64().ok_or_else(|| typ(format!("{n} length must be integer")))?;
            if target < 0 || pad.is_empty() { return Ok(D::Null); }
            let target = target as usize;
            chk_len(target.saturating_mul(4), n)?;
            let cs: Vec<char> = s.chars().collect();
            if cs.len() >= target { return Ok(D::String(cs[..target].iter().collect())); }
            let pcs: Vec<char> = pad.chars().collect();
            let need = target - cs.len();
            let fill: String = (0..need).map(|i| pcs[i % pcs.len()]).collect();
            let out = if n == "LPAD" { format!("{fill}{s}") } else { format!("{s}{fill}") };
            chk_len(out.len(), n)?;
            Ok(D::String(out))
        }
        "MID" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() || args.get(2).is_some_and(D::is_null) {
                return Ok(D::Null);
            }
            let cs: Vec<char> = d_str(&args[0]).chars().collect();
            let pos = args[1].as_i64().unwrap_or(1);
            let len_chars = cs.len();
            let start = match pos.cmp(&0) {
                std::cmp::Ordering::Equal => return Ok(D::String(String::new())),
                std::cmp::Ordering::Greater => usize::try_from(pos - 1).unwrap_or(len_chars),
                std::cmp::Ordering::Less => match (len_chars as u64).checked_sub(pos.unsigned_abs()) {
                    Some(k) => k as usize,
                    None => return Ok(D::String(String::new())),
                },
            };
            if start >= len_chars { return Ok(D::String(String::new())); }
            let end = args.get(2).map_or(len_chars, |l| {
                let take = usize::try_from(l.as_i64().unwrap_or(0).max(0)).unwrap_or(len_chars);
                start.saturating_add(take).min(len_chars)
            });
            Ok(D::String(cs[start..end].iter().collect()))
        }
        "FORMAT" => eval_format_fn(args),
        "OCTET_LENGTH" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let bytes = match &args[0] { D::Bytes(b) => b.len(), other => d_str(other).len() };
            Ok(D::Int64(bytes as i64))
        }
        "BIT_LENGTH" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let bytes = match &args[0] { D::Bytes(b) => b.len(), other => d_str(other).len() };
            Ok(D::Int64((bytes as i64).saturating_mul(8)))
        }
        "INSERT" => {
            req(4)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() || args[3].is_null() {
                return Ok(D::Null);
            }
            let (s, newstr) = (d_str(&args[0]), d_str(&args[3]));
            let pos = args[1].as_i64().ok_or_else(|| typ("INSERT position must be integer"))?;
            let len = args[2].as_i64().ok_or_else(|| typ("INSERT length must be integer"))?;
            let cs: Vec<char> = s.chars().collect();
            let slen = cs.len();
            if pos < 1 || (pos as usize) > slen {
                return Ok(D::String(s));
            }
            let start = (pos - 1) as usize;
            let cut = if len < 0 { slen - start } else { (len as usize).min(slen - start) };
            chk_len(s.len().saturating_add(newstr.len()), n)?;
            let mut out = String::with_capacity(s.len().saturating_add(newstr.len()));
            for &ch in &cs[..start] { out.push(ch); }
            out.push_str(&newstr);
            for &ch in &cs[start + cut..] { out.push(ch); }
            chk_len(out.len(), n)?;
            Ok(D::String(out))
        }
        "BIN" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let u = datum_to_u64_mysql(&args[0])?;
            Ok(D::String(format!("{u:b}")))
        }
        "OCT" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let u = datum_to_u64_mysql(&args[0])?;
            Ok(D::String(format!("{u:o}")))
        }
        "CONV" => eval_conv_fn(args),
        "SUBSTRING_INDEX" => {
            req(3)?;
            if args[0].is_null() || args[1].is_null() || args[2].is_null() { return Ok(D::Null); }
            let (s, delim) = (d_str(&args[0]), d_str(&args[1]));
            let count = args[2].as_i64().ok_or_else(|| typ("SUBSTRING_INDEX count must be integer"))?;
            if count == 0 || delim.is_empty() { return Ok(D::String(String::new())); }
            if count > 0 {
                let mut pos = 0usize;
                let mut found = 0i64;
                while let Some(rel) = s[pos..].find(&delim) {
                    found += 1;
                    if found == count { return Ok(D::String(s[..pos + rel].into())); }
                    pos += rel + delim.len();
                }
                Ok(D::String(s))
            } else {
                let need = count.unsigned_abs() as usize;
                let matches: Vec<usize> = s.match_indices(&delim).map(|(i, _)| i).collect();
                if matches.len() < need { return Ok(D::String(s)); }
                let idx = matches[matches.len() - need] + delim.len();
                Ok(D::String(s[idx..].into()))
            }
        }
        "INSTR" => {
            req(2)?;
            // INSTR(str, substr) is LOCATE(substr, str)
            let swapped = [args[1].clone(), args[0].clone()];
            let ci = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope).is_case_insensitive() } else { true };
            crate::expr::mysql_locate(&swapped, ci)
        }
        "REVERSE" => { req(1)?; Ok(if args[0].is_null() { D::Null } else { D::String(d_str(&args[0]).chars().rev().collect()) }) }
        "REPEAT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let s = d_str(&args[0]);
            let cnt = args[1].as_i64().ok_or_else(|| typ("REPEAT count must be integer"))?;
            if cnt <= 0 || s.is_empty() { return Ok(D::String(String::new())); }
            let cnt = cnt as usize;
            chk_len(s.len().saturating_mul(cnt), n)?;
            Ok(D::String(s.repeat(cnt)))
        }
        "SPACE" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let cnt = args[0].as_i64().ok_or_else(|| typ("SPACE count must be integer"))?;
            if cnt <= 0 { return Ok(D::String(String::new())); }
            let cnt = cnt as usize;
            chk_len(cnt, n)?;
            Ok(D::String(" ".repeat(cnt)))
        }
        "ASCII" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let b = match &args[0] { D::Bytes(b) => b.first().copied(), _ => d_str(&args[0]).as_bytes().first().copied() };
            Ok(D::Int64(b.unwrap_or(0) as i64))
        }
        "ORD" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = d_str(&args[0]);
            let Some(ch) = s.chars().next() else { return Ok(D::Int64(0)); };
            let mut buf = [0u8; 4];
            let enc = ch.encode_utf8(&mut buf).as_bytes();
            let val = enc.iter().fold(0i64, |acc, &b| (acc << 8) | i64::from(b));
            Ok(D::Int64(val))
        }
        "CHAR" => {
            let mut bytes = Vec::new();
            for a in args {
                if a.is_null() { continue; }
                let v = a.as_i64().ok_or_else(|| typ("CHAR expects integer"))?;
                if v < 0 { continue; }
                let mut u = v as u64;
                if u == 0 { bytes.push(0); continue; }
                let mut tmp = Vec::new();
                while u > 0 { tmp.push((u & 0xFF) as u8); u >>= 8; }
                tmp.reverse();
                bytes.extend_from_slice(&tmp);
            }
            chk_len(bytes.len(), n)?;
            Ok(D::Bytes(bytes.into()))
        }
        "UNHEX" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = d_str(&args[0]);
            let padded = if s.len() % 2 == 1 { format!("0{s}") } else { s };
            Ok(hex::decode(&padded).map(|b| D::Bytes(b.into())).unwrap_or(D::Null))
        }
        "TO_BASE64" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let owned;
            let raw: &[u8] = match &args[0] {
                D::Bytes(b) => b.as_ref(),
                _ => { owned = d_str(&args[0]); owned.as_bytes() }
            };
            chk_len(raw.len().div_ceil(3).saturating_mul(4), n)?;
            let enc = base64::engine::general_purpose::STANDARD.encode(raw);
            Ok(D::String(enc))
        }
        "FROM_BASE64" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let cleaned: String = d_str(&args[0]).chars().filter(|c| !c.is_ascii_whitespace()).collect();
            Ok(base64::engine::general_purpose::STANDARD.decode(cleaned.as_bytes())
                .map(|b| D::Bytes(b.into())).unwrap_or(D::Null))
        }
        "FIND_IN_SET" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let (needle, hay) = (d_str(&args[0]), d_str(&args[1]));
            if needle.contains(',') || hay.is_empty() { return Ok(D::Int64(0)); }
            let col = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope) } else { Collation::MysqlGeneralCi };
            let pos = hay.split(',').position(|p| cmp_datum_collation(&D::String(p.into()), &D::String(needle.clone()), col) == std::cmp::Ordering::Equal);
            Ok(D::Int64(pos.map_or(0, |i| (i + 1) as i64)))
        }
        "FIELD" => {
            req(2)?;
            if args[0].is_null() { return Ok(D::Int64(0)); }
            let col = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope) } else { Collation::MysqlGeneralCi };
            for (i, v) in args[1..].iter().enumerate() {
                if !v.is_null() && cmp_datum_collation(&args[0], v, col) == std::cmp::Ordering::Equal {
                    return Ok(D::Int64((i + 1) as i64));
                }
            }
            Ok(D::Int64(0))
        }
        "ELT" => {
            req(2)?;
            if args[0].is_null() { return Ok(D::Null); }
            let idx = args[0].as_i64().unwrap_or(0);
            if idx < 1 || idx as usize >= args.len() { return Ok(D::Null); }
            Ok(args[idx as usize].clone())
        }
        "QUOTE" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::String("NULL".into())); }
            Ok(D::String(crate::parser::quote_mysql_string(&d_str(&args[0]), '\'')))
        }
        "STRCMP" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let col = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope) } else { Collation::MysqlGeneralCi };
            let v = match cmp_datum_collation(&D::String(d_str(&args[0])), &D::String(d_str(&args[1])), col) {
                std::cmp::Ordering::Less => -1,
                std::cmp::Ordering::Equal => 0,
                std::cmp::Ordering::Greater => 1,
            };
            Ok(D::Int64(v))
        }
        "REGEXP_LIKE" => {
            req(2)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            let ci = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope).is_case_insensitive() } else { true };
            let mt = args.get(2).map(d_str);
            let re = compile_mysql_regex(&d_str(&args[1]), mt.as_deref(), ci)?;
            Ok(D::Bool(re.is_match(&d_str(&args[0]))))
        }
        "REGEXP_REPLACE" => {
            req(3)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            let (s, pat, repl_raw) = (d_str(&args[0]), d_str(&args[1]), d_str(&args[2]));
            chk_len(repl_raw.len(), n)?;
            let repl = translate_mysql_regex_repl(&repl_raw);
            let pos = args.get(3).and_then(D::as_i64).unwrap_or(1);
            if pos < 1 { return Err(sem("REGEXP_REPLACE position must be >= 1")); }
            let occ = args.get(4).and_then(D::as_i64).unwrap_or(0);
            if occ < 0 { return Err(sem("REGEXP_REPLACE occurrence must be >= 0")); }
            let mt = args.get(5).map(d_str);
            let ci = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope).is_case_insensitive() } else { true };
            let re = compile_mysql_regex(&pat, mt.as_deref(), ci)?;
            let byte_pos = s.char_indices().nth((pos - 1) as usize).map_or(s.len(), |(i, _)| i);
            let (head, tail) = s.split_at(byte_pos);
            // Stream replacements with strict `MAX_STR_BYTES` enforcement BEFORE allocation explodes (prevents OOM DoS).
            let mut out = String::with_capacity(s.len().min(MAX_STR_BYTES));
            chk_len(head.len(), n)?;
            out.push_str(head);
            let mut last = 0usize;
            let mut cur = 0i64;
            for caps in re.captures_iter(tail) {
                let m = caps.get(0).unwrap();
                let seg = &tail[last..m.start()];
                chk_len(out.len().saturating_add(seg.len()), n)?;
                out.push_str(seg);
                cur += 1;
                if occ == 0 || cur == occ {
                    expand_regex_repl_bounded(&caps, &repl, &mut out, n)?;
                } else {
                    chk_len(out.len().saturating_add(m.as_str().len()), n)?;
                    out.push_str(m.as_str());
                }
                last = m.end();
                if occ > 0 && cur == occ {
                    break;
                }
            }
            let rem = &tail[last..];
            chk_len(out.len().saturating_add(rem.len()), n)?;
            out.push_str(rem);
            Ok(D::String(out))
        }
        "REGEXP_SUBSTR" => {
            req(2)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            let (s, pat) = (d_str(&args[0]), d_str(&args[1]));
            let pos = args.get(2).and_then(D::as_i64).unwrap_or(1);
            let occ = args.get(3).and_then(D::as_i64).unwrap_or(1);
            if pos < 1 || occ < 1 { return Err(sem("REGEXP_SUBSTR pos/occurrence must be >= 1")); }
            let mt = args.get(4).map(d_str);
            let ci = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope).is_case_insensitive() } else { true };
            let re = compile_mysql_regex(&pat, mt.as_deref(), ci)?;
            let byte_pos = s.char_indices().nth((pos - 1) as usize).map_or(s.len(), |(i, _)| i);
            let tail = &s[byte_pos..];
            Ok(re.find_iter(tail).nth((occ - 1) as usize).map_or(D::Null, |m| D::String(m.as_str().into())))
        }
        "REGEXP_INSTR" => {
            req(2)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            let (s, pat) = (d_str(&args[0]), d_str(&args[1]));
            let pos = args.get(2).and_then(D::as_i64).unwrap_or(1);
            let occ = args.get(3).and_then(D::as_i64).unwrap_or(1);
            let ret_opt = args.get(4).and_then(D::as_i64).unwrap_or(0);
            if pos < 1 || occ < 1 { return Err(sem("REGEXP_INSTR pos/occurrence must be >= 1")); }
            let mt = args.get(5).map(d_str);
            let ci = if ae.len() >= 2 { pair_col(ae[0], ae[1], scope).is_case_insensitive() } else { true };
            let re = compile_mysql_regex(&pat, mt.as_deref(), ci)?;
            let byte_pos = s.char_indices().nth((pos - 1) as usize).map_or(s.len(), |(i, _)| i);
            let tail = &s[byte_pos..];
            let Some(m) = re.find_iter(tail).nth((occ - 1) as usize) else { return Ok(D::Int64(0)); };
            let offset_bytes = byte_pos + if ret_opt == 1 { m.end() } else { m.start() };
            let char_pos = s[..offset_bytes].chars().count() as i64 + 1;
            Ok(D::Int64(char_pos))
        }

        // ===== Math & Hash =====
        "MOD" => {
            req(2)?;
            crate::expr::eval_binary_datum(&args[0], &sqlparser::ast::BinaryOperator::Modulo, &args[1], Collation::Utf8mb4Bin)
        }
        "TRUNCATE" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let d = args[1].as_i64().ok_or_else(|| typ("TRUNCATE digits must be integer"))?;
            match &args[0] {
                D::Float64(f) => {
                    if !f.is_finite() {
                        return Ok(D::Float64(*f));
                    }
                    if d == 0 {
                        return Ok(D::Float64(f.trunc()));
                    }
                    if d > 0 {
                        if d > 308 {
                            return Ok(D::Float64(*f));
                        }
                        let factor = 10f64.powi(d as i32);
                        let scaled = f * factor;
                        Ok(D::Float64(if scaled.is_finite() { scaled.trunc() / factor } else { *f }))
                    } else {
                        let abs_d = d.unsigned_abs();
                        if abs_d > 308 {
                            return Ok(D::Float64(0.0));
                        }
                        let factor = 10f64.powi(abs_d as i32);
                        Ok(D::Float64((f / factor).trunc() * factor))
                    }
                }
                D::WideDecimal(w) => {
                    let out = if d >= 0 {
                        let scale = d.min(64);
                        w.with_scale_round(scale, bigdecimal::RoundingMode::Down)
                    } else {
                        let abs_d = d.unsigned_abs();
                        if abs_d > 1000 {
                            bigdecimal::BigDecimal::from(0)
                        } else {
                            let scale = -(abs_d as i64);
                            w.with_scale_round(scale, bigdecimal::RoundingMode::Down)
                                .with_scale(0)
                        }
                    };
                    Ok(D::exact_decimal(out))
                }
                v => {
                    let dec = v.as_decimal().ok_or_else(|| typ("TRUNCATE expects numeric"))?;
                    if d >= 0 {
                        Ok(D::Decimal(dec.trunc_with_scale(d.min(28) as u32)))
                    } else {
                        let abs_d = d.unsigned_abs();
                        if abs_d >= 29 {
                            Ok(D::Decimal(Decimal::ZERO))
                        } else {
                            let p = Decimal::from_i128_with_scale(10_i128.pow(abs_d as u32), 0);
                            let q = (dec / p).trunc();
                            let res = q.checked_mul(p).ok_or_else(|| oor("TRUNCATE overflow"))?;
                            Ok(D::Decimal(res))
                        }
                    }
                }
            }
        }
        "POW" | "POWER" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let (a, b) = (args[0].as_f64().ok_or_else(|| typ("POW expects numeric"))?, args[1].as_f64().ok_or_else(|| typ("POW expects numeric"))?);
            let r = a.powf(b);
            if !r.is_finite() { return Err(oor("POW result out of range")); }
            Ok(D::Float64(r))
        }
        "SQRT" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let x = args[0].as_f64().ok_or_else(|| typ("SQRT expects numeric"))?;
            if !x.is_finite() || x < 0.0 { return Ok(D::Null); }
            Ok(D::Float64(x.sqrt()))
        }
        "SIGN" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = match &args[0] {
                D::Int64(i) => i.signum(),
                D::UInt64(u) => if *u == 0 { 0 } else { 1 },
                D::Decimal(d) => if d.is_zero() { 0 } else if d.is_sign_negative() { -1 } else { 1 },
                D::WideDecimal(w) => match w.sign() {
                    bigdecimal::num_bigint::Sign::Minus => -1,
                    bigdecimal::num_bigint::Sign::NoSign => 0,
                    bigdecimal::num_bigint::Sign::Plus => 1,
                },
                v => {
                    let f = v.as_f64().ok_or_else(|| typ("SIGN expects numeric"))?;
                    if f == 0.0 { 0 } else if f < 0.0 { -1 } else { 1 }
                }
            };
            Ok(D::Int64(s))
        }
        "RAND" => {
            let val: f64 = match args.first() {
                None | Some(D::Null) => rand::rng().random::<f64>(),
                Some(v) => {
                    let seed = datum_to_u64_mysql(v).unwrap_or(0);
                    next_seeded_rand(seed, ae)
                }
            };
            Ok(D::Float64(val))
        }
        "COT" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let x = args[0].as_f64().ok_or_else(|| typ("COT expects numeric"))?;
            let t = x.tan();
            if t == 0.0 || !t.is_finite() { return Err(oor("COT result out of range")); }
            let r = 1.0 / t;
            if !r.is_finite() { return Err(oor("COT result out of range")); }
            Ok(D::Float64(r))
        }
        "BIT_COUNT" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let cnt: i64 = match &args[0] {
                D::Bytes(b) => b.iter().map(|byte| i64::from(byte.count_ones())).sum(),
                other => i64::from(datum_to_u64_mysql(other)?.count_ones()),
            };
            Ok(D::Int64(cnt))
        }
        "PI" => Ok(D::Float64(std::f64::consts::PI)),
        "EXP" | "LN" | "LOG2" | "LOG10" | "SIN" | "COS" | "TAN" | "ASIN" | "ACOS" | "DEGREES" | "RADIANS" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let x = args[0].as_f64().ok_or_else(|| typ(format!("{n} expects numeric")))?;
            let r = match n {
                "EXP" => x.exp(),
                "LN" => if x <= 0.0 { return Ok(D::Null); } else { x.ln() },
                "LOG2" => if x <= 0.0 { return Ok(D::Null); } else { x.log2() },
                "LOG10" => if x <= 0.0 { return Ok(D::Null); } else { x.log10() },
                "SIN" => x.sin(), "COS" => x.cos(), "TAN" => x.tan(),
                "ASIN" => if !(-1.0..=1.0).contains(&x) { return Ok(D::Null); } else { x.asin() },
                "ACOS" => if !(-1.0..=1.0).contains(&x) { return Ok(D::Null); } else { x.acos() },
                "DEGREES" => x.to_degrees(),
                _ => x.to_radians(),
            };
            if !r.is_finite() { return Err(oor(format!("{n} result out of range"))); }
            Ok(D::Float64(r))
        }
        "LOG" => {
            req(1)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            if args.len() == 1 {
                let x = args[0].as_f64().ok_or_else(|| typ("LOG expects numeric"))?;
                if !x.is_finite() || x <= 0.0 { return Ok(D::Null); }
                let r = x.ln();
                Ok(if r.is_finite() { D::Float64(r) } else { D::Null })
            } else {
                let (b, x) = (args[0].as_f64().ok_or_else(|| typ("LOG expects numeric"))?, args[1].as_f64().ok_or_else(|| typ("LOG expects numeric"))?);
                if !b.is_finite() || !x.is_finite() || b <= 0.0 || b == 1.0 || x <= 0.0 { return Ok(D::Null); }
                let r = x.log(b);
                Ok(if r.is_finite() { D::Float64(r) } else { D::Null })
            }
        }
        "ATAN" | "ATAN2" => {
            req(1)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            if args.len() == 1 && n == "ATAN" {
                let x = args[0].as_f64().ok_or_else(|| typ("ATAN expects numeric"))?;
                if !x.is_finite() { return Err(oor("ATAN input out of range")); }
                Ok(D::Float64(x.atan()))
            } else {
                req(2)?;
                let (y, x) = (args[0].as_f64().ok_or_else(|| typ("ATAN2 expects numeric"))?, args[1].as_f64().ok_or_else(|| typ("ATAN2 expects numeric"))?);
                if !y.is_finite() || !x.is_finite() { return Err(oor("ATAN2 input out of range")); }
                Ok(D::Float64(y.atan2(x)))
            }
        }
        "CRC32" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let bytes: Vec<u8> = match &args[0] { D::Bytes(b) => b.to_vec(), _ => d_str(&args[0]).into_bytes() };
            Ok(D::Int64(i64::from(crc32fast::hash(&bytes))))
        }
        "MD5" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let bytes: Vec<u8> = match &args[0] { D::Bytes(b) => b.to_vec(), _ => d_str(&args[0]).into_bytes() };
            Ok(D::String(md5_hex(&bytes)))
        }
        "SHA1" | "SHA" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let bytes: Vec<u8> = match &args[0] { D::Bytes(b) => b.to_vec(), _ => d_str(&args[0]).into_bytes() };
            Ok(D::String(sha1_hex(&bytes)))
        }
        "SHA2" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() { return Ok(D::Null); }
            let bytes: Vec<u8> = match &args[0] { D::Bytes(b) => b.to_vec(), _ => d_str(&args[0]).into_bytes() };
            let bits = args[1].as_i64().unwrap_or(-1);
            let h = match bits {
                0 | 256 => hex::encode(sha2::Sha256::digest(&bytes)),
                224 => hex::encode(sha2::Sha224::digest(&bytes)),
                384 => hex::encode(sha2::Sha384::digest(&bytes)),
                512 => hex::encode(sha2::Sha512::digest(&bytes)),
                _ => return Ok(D::Null),
            };
            Ok(D::String(h))
        }

        // ===== UUID, Crypto & Network =====
        "UUID" => Ok(D::String(uuid::Uuid::new_v4().to_string())),
        "IS_UUID" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            Ok(D::Int64(i64::from(parse_mysql_uuid(&d_str(&args[0])).is_some())))
        }
        "UUID_TO_BIN" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let u = parse_mysql_uuid(&d_str(&args[0]))
                .ok_or_else(|| typ("Incorrect string value for UUID_TO_BIN"))?;
            let swap = args.get(1).and_then(D::as_i64).unwrap_or(0) != 0;
            let b = u.as_bytes();
            let out: [u8; 16] = if swap {
                [
                    b[6], b[7], b[4], b[5], b[0], b[1], b[2], b[3],
                    b[8], b[9], b[10], b[11], b[12], b[13], b[14], b[15],
                ]
            } else {
                *b
            };
            Ok(D::Bytes(bytes::Bytes::copy_from_slice(&out)))
        }
        "BIN_TO_UUID" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let mut owned = String::new();
            let raw = datum_as_raw_bytes(&args[0], &mut owned);
            if raw.len() != 16 {
                return Err(typ("Incorrect string value for BIN_TO_UUID (expected 16 bytes)"));
            }
            let swap = args.get(1).and_then(D::as_i64).unwrap_or(0) != 0;
            let arr: [u8; 16] = if swap {
                [
                    raw[4], raw[5], raw[6], raw[7], raw[2], raw[3], raw[0], raw[1],
                    raw[8], raw[9], raw[10], raw[11], raw[12], raw[13], raw[14], raw[15],
                ]
            } else {
                raw.try_into().unwrap()
            };
            Ok(D::String(uuid::Uuid::from_bytes(arr).to_string()))
        }
        "AES_ENCRYPT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() || args.get(2).is_some_and(D::is_null) {
                return Ok(D::Null);
            }
            let (mut o_pt, mut o_key, mut o_iv) = (String::new(), String::new(), String::new());
            let pt = datum_as_raw_bytes(&args[0], &mut o_pt);
            let key = datum_as_raw_bytes(&args[1], &mut o_key);
            chk_len(pt.len().saturating_add(16), n)?;
            let iv_arr: Option<[u8; 16]> = if let Some(iv_arg) = args.get(2) {
                let iv_b = datum_as_raw_bytes(iv_arg, &mut o_iv);
                if iv_b.len() < 16 {
                    return Err(sem("AES_ENCRYPT init_vector must be at least 16 bytes"));
                }
                Some(iv_b[..16].try_into().unwrap())
            } else {
                None
            };
            Ok(D::Bytes(aes128_encrypt_mysql(pt, key, iv_arr.as_ref()).into()))
        }
        "AES_DECRYPT" => {
            req(2)?;
            if args[0].is_null() || args[1].is_null() || args.get(2).is_some_and(D::is_null) {
                return Ok(D::Null);
            }
            let (mut o_ct, mut o_key, mut o_iv) = (String::new(), String::new(), String::new());
            let ct = datum_as_raw_bytes(&args[0], &mut o_ct);
            let key = datum_as_raw_bytes(&args[1], &mut o_key);
            chk_len(ct.len(), n)?;
            let iv_arr: Option<[u8; 16]> = if let Some(iv_arg) = args.get(2) {
                let iv_b = datum_as_raw_bytes(iv_arg, &mut o_iv);
                if iv_b.len() < 16 {
                    return Err(sem("AES_DECRYPT init_vector must be at least 16 bytes"));
                }
                Some(iv_b[..16].try_into().unwrap())
            } else {
                None
            };
            Ok(aes128_decrypt_mysql(ct, key, iv_arr.as_ref()).map_or(D::Null, |p| D::Bytes(p.into())))
        }
        "RANDOM_BYTES" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let len = args[0].as_i64().ok_or_else(|| typ("RANDOM_BYTES length must be integer"))?;
            if !(1..=1024).contains(&len) {
                return Err(oor("RANDOM_BYTES length must be between 1 and 1024"));
            }
            let mut buf = vec![0u8; len as usize];
            rand::rng().fill_bytes(&mut buf);
            Ok(D::Bytes(buf.into()))
        }
        "INET_ATON" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            Ok(parse_inet_aton(&d_str(&args[0])).map_or(D::Null, |v| D::Int64(i64::from(v))))
        }
        "INET_NTOA" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let v: i64 = match &args[0] {
                D::UInt64(u) => if *u > u64::from(u32::MAX) { return Ok(D::Null); } else { *u as i64 },
                other => match other.as_i64() {
                    Some(x) if (0..=i64::from(u32::MAX)).contains(&x) => x,
                    _ => return Ok(D::Null),
                },
            };
            Ok(D::String(Ipv4Addr::from(v as u32).to_string()))
        }
        "INET6_ATON" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = d_str(&args[0]);
            if let Ok(v4) = s.parse::<Ipv4Addr>() {
                Ok(D::Bytes(bytes::Bytes::copy_from_slice(&v4.octets())))
            } else if let Ok(v6) = s.parse::<Ipv6Addr>() {
                Ok(D::Bytes(bytes::Bytes::copy_from_slice(&v6.octets())))
            } else {
                Ok(D::Null)
            }
        }
        "INET6_NTOA" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let mut owned = String::new();
            let raw = datum_as_raw_bytes(&args[0], &mut owned);
            match raw.len() {
                4 => Ok(D::String(Ipv4Addr::from(<[u8; 4]>::try_from(raw).unwrap()).to_string())),
                16 => Ok(D::String(Ipv6Addr::from(<[u8; 16]>::try_from(raw).unwrap()).to_string())),
                _ => Ok(D::Null),
            }
        }
        "IS_IPV4" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Int64(0)); }
            Ok(D::Int64(i64::from(d_str(&args[0]).parse::<Ipv4Addr>().is_ok())))
        }
        "IS_IPV6" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Int64(0)); }
            Ok(D::Int64(i64::from(d_str(&args[0]).parse::<Ipv6Addr>().is_ok())))
        }
        "IS_IPV4_COMPAT" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Int64(0)); }
            let mut owned = String::new();
            let raw = datum_as_raw_bytes(&args[0], &mut owned);
            Ok(D::Int64(i64::from(raw.len() == 16 && raw[..12] == [0u8; 12])))
        }
        "IS_IPV4_MAPPED" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Int64(0)); }
            let mut owned = String::new();
            let raw = datum_as_raw_bytes(&args[0], &mut owned);
            Ok(D::Int64(i64::from(raw.len() == 16 && raw[..10] == [0u8; 10] && raw[10] == 0xff && raw[11] == 0xff)))
        }

        // ===== Context & Utility =====
        "DATABASE" | "SCHEMA" => {
            let db = crate::qos::CURRENT_DATABASE.try_with(Clone::clone).unwrap_or_else(|_| simpledb_common::DEFAULT_DATABASE.into());
            Ok(D::String(db))
        }
        "LAST_INSERT_ID" => {
            if let Some(v) = args.first() {
                if v.is_null() { return Ok(D::Null); }
                let id = match v {
                    D::UInt64(u) => *u,
                    D::Int64(i) if *i >= 0 => *i as u64,
                    D::Bool(b) => u64::from(*b),
                    D::Decimal(d) => d.trunc().to_u64()
                        .ok_or_else(|| typ("LAST_INSERT_ID expects non-negative integer"))?,
                    D::WideDecimal(w) => {
                        use bigdecimal::ToPrimitive as _;
                        w.with_scale(0).to_u64()
                            .ok_or_else(|| typ("LAST_INSERT_ID expects non-negative integer"))?
                    }
                    D::String(s) => s.trim().parse::<u64>().ok()
                        .or_else(|| v.as_i64().and_then(|x| u64::try_from(x).ok()))
                        .ok_or_else(|| typ("LAST_INSERT_ID expects non-negative integer"))?,
                    _ => v.as_i64().and_then(|x| u64::try_from(x).ok())
                        .ok_or_else(|| typ("LAST_INSERT_ID expects non-negative integer"))?,
                };
                crate::session::set_last_insert_id(id);
                Ok(D::UInt64(id))
            } else {
                Ok(D::UInt64(crate::session::get_last_insert_id()))
            }
        }

        // ===== Extended JSON (P2) =====
        "JSON_ARRAY_INSERT" => eval_json_array_insert(args),
        "JSON_STORAGE_SIZE" => eval_json_storage_size(args),
        "JSON_MERGE_PRESERVE" => {
            req(2)?;
            if args.iter().any(D::is_null) { return Ok(D::Null); }
            let mut acc = expr::datum_to_jsonb(&args[0])?.as_ref().to_serde_value();
            let mut nodes = 0usize;
            for a in &args[1..] {
                let next = expr::datum_to_jsonb(a)?.as_ref().to_serde_value();
                acc = json_merge_preserve_val(acc, next, 0, &mut nodes)?;
            }
            let jb = Jsonb::try_from_serde_value(&acc)?;
            chk_len(jb.as_bytes().len(), n)?;
            Ok(D::Jsonb(jb))
        }
        "JSON_PRETTY" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let jb = expr::datum_to_jsonb(&args[0])?;
            struct BoundedWriter { buf: Vec<u8>, limit: usize, exceeded: bool }
            impl std::io::Write for BoundedWriter {
                fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                    if self.buf.len().saturating_add(data.len()) > self.limit {
                        self.exceeded = true;
                        return Err(std::io::Error::other("length limit exceeded"));
                    }
                    self.buf.extend_from_slice(data);
                    Ok(data.len())
                }
                fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
            }
            let mut w = BoundedWriter {
                buf: Vec::with_capacity(jb.as_bytes().len().min(4096)),
                limit: MAX_STR_BYTES,
                exceeded: false,
            };
            if let Err(e) = serde_json::to_writer_pretty(&mut w, &jb.as_ref()) {
                if w.exceeded {
                    return Err(lim(format!("JSON_PRETTY result exceeds max string length ({MAX_STR_BYTES} bytes)")));
                }
                return Err(DbError::InvalidJson(e.to_string()));
            }
            let pretty = String::from_utf8(w.buf).map_err(|e| DbError::InvalidJson(e.to_string()))?;
            Ok(D::String(pretty))
        }
        _ => Err(unsup(format!("unsupported SQL function '{n}'"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{QueryRequestOpts, SqlEngine};
    use simpledb_catalog::{CatalogManager, TenantRegistry};
    use simpledb_common::config::{ObjectStoreConfig, StorageConfig, TxnConfig};
    use simpledb_common::TenantContext;
    use simpledb_storage::PrimaryStorage;
    use simpledb_txn::TxnManager;
    use std::str::FromStr;
    use std::sync::Arc;

    async fn setup_sql() -> (Arc<SqlEngine>, TenantContext) {
        let scfg = StorageConfig {
            object_store: ObjectStoreConfig::Memory,
            group_commit_interval_ms: 1,
            ..Default::default()
        };
        let engine = PrimaryStorage::open(scfg).await.unwrap();
        let tenants = TenantRegistry::new(engine.clone());
        tenants.bootstrap().await.unwrap();
        let (_, key) = tenants.create_tenant("mfuncs".into(), None).await.unwrap();
        let tenant = tenants.authenticate("mfuncs", Some(&key), true).await.unwrap();
        let catalog = CatalogManager::new(engine.clone());
        let txn_mgr = TxnManager::new("c1", TxnConfig::default(), engine.clone());
        let sql = SqlEngine::new(engine, txn_mgr, catalog, tenants, 8192, 500);
        (sql, tenant)
    }

    async fn query(sql: &SqlEngine, t: &TenantContext, q: &str) -> Vec<Vec<D>> {
        sql.execute(t, QueryRequestOpts::default(), q, &[])
            .await
            .unwrap_or_else(|e| panic!("SQL failed: {q}\nerr: {e}"))
            .rows
    }

    #[tokio::test]
    async fn bugfix_regexp_replace_lpad_rand_last_insert_id() {
        let (sql, t) = setup_sql().await;

        // 1. REGEXP_REPLACE backreferences (\1..\9, \0, \\) + literal $ escaping
        let r = query(
            &sql,
            &t,
            r"SELECT REGEXP_REPLACE('abc', '(b)', '\\1\\1'),
                     REGEXP_REPLACE('foo-bar', '([a-z]+)-([a-z]+)', '\\2:\\1'),
                     REGEXP_REPLACE('abc', '(b)', '[\\0]'),
                     REGEXP_REPLACE('abc', '(b)', '\\\\1'),
                     REGEXP_REPLACE('abc', '(b)', '$1')",
        )
        .await;
        assert_eq!(r[0][0], D::String("abbc".into()));
        assert_eq!(r[0][1], D::String("bar:foo".into()));
        assert_eq!(r[0][2], D::String("a[b]c".into()));
        assert_eq!(r[0][3], D::String("a\\1c".into()));
        assert_eq!(r[0][4], D::String("a$1c".into()));

        // 2. LPAD / RPAD empty padstr -> NULL per MySQL 8.0/8.4
        let r = query(
            &sql,
            &t,
            "SELECT LPAD('hi', 4, ''), LPAD('hi', 1, ''), RPAD('hi', 4, ''), RPAD('hi', 0, ''), LPAD('hi', 4, 'x'), RPAD('hi', 4, 'x')",
        )
        .await;
        assert_eq!(r[0][0], D::Null);
        assert_eq!(r[0][1], D::Null);
        assert_eq!(r[0][2], D::Null);
        assert_eq!(r[0][3], D::Null);
        assert_eq!(r[0][4], D::String("xxhi".into()));
        assert_eq!(r[0][5], D::String("hixx".into()));

        // 3. RAND(seed) produces distinct deterministic floats across rows in one statement
        //    and repeats the exact same sequence on a subsequent statement!
        reset_rand_fallback_state();
        let r1 = query(&sql, &t, "SELECT RAND(42) FROM (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) t").await;
        assert_eq!(r1.len(), 3);
        let v0 = r1[0][0].as_f64().unwrap();
        let v1 = r1[1][0].as_f64().unwrap();
        let v2 = r1[2][0].as_f64().unwrap();
        assert_ne!(v0, v1, "RAND(42) must produce distinct values across rows");
        assert_ne!(v1, v2);
        assert_ne!(v0, v2);
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        let r2 = query(&sql, &t, "SELECT RAND(42) FROM (SELECT 1 UNION ALL SELECT 2 UNION ALL SELECT 3) t").await;
        assert_eq!(r1, r2, "RAND(42) must be reproducible across separate statements");

        // Also verify explicit task-local `scope_stmt_rand` + `eval_rand_seeded`
        let s_out = scope_stmt_rand(async {
            let a = eval_mysql_func("RAND", &[D::Int64(7)], &[], &RowScope::default()).unwrap();
            let b = eval_mysql_func("RAND", &[D::Int64(7)], &[], &RowScope::default()).unwrap();
            (a, b)
        })
        .await;
        assert_ne!(s_out.0, s_out.1);
        let mut slot = None;
        let x1 = eval_rand_seeded(7, &mut slot);
        let x2 = eval_rand_seeded(7, &mut slot);
        assert_eq!(s_out.0, D::Float64(x1));
        assert_eq!(s_out.1, D::Float64(x2));

        // 4. LAST_INSERT_ID(expr) preserves UInt64 > i64::MAX
        let big_u64 = u64::MAX - 7;
        let lid = eval_extended_fn("LAST_INSERT_ID", &[D::UInt64(big_u64)], &[], &RowScope::default()).unwrap();
        assert_eq!(lid, D::UInt64(big_u64));
        let r = query(&sql, &t, "SELECT LAST_INSERT_ID(18446744073709551615)").await;
        assert_eq!(r[0][0], D::UInt64(u64::MAX));
    }

    #[tokio::test]
    async fn bugfix_week_modes_date_format_str_to_date_intervals_and_unix_ts() {
        let (sql, t) = setup_sql().await;

        // WEEK(date, mode) across all 8 MySQL modes 0..=7
        let r = query(
            &sql,
            &t,
            "SELECT WEEK('2008-02-20', 0), WEEK('2008-02-20', 1),
                    WEEK('2008-12-31', 1), WEEK('2008-12-31', 3),
                    WEEK('2000-01-01', 0), WEEK('2000-01-01', 2),
                    WEEK('2008-01-01', 4), WEEK('2008-01-01', 5),
                    WEEK('2008-01-01', 6), WEEK('2008-01-01', 7)",
        )
        .await;
        assert_eq!(r[0][0], D::Int64(7));
        assert_eq!(r[0][1], D::Int64(8));
        assert_eq!(r[0][2], D::Int64(53));
        assert_eq!(r[0][3], D::Int64(1));
        assert_eq!(r[0][4], D::Int64(0));
        assert_eq!(r[0][5], D::Int64(52));
        assert_eq!(r[0][6], D::Int64(1)); // 2008-01-01 Tue, Sun-first >=4 days in 2008 (Tue..Sat = 5 days) -> week 1
        assert_eq!(r[0][7], D::Int64(0)); // 2008-01-01 Tue, Mon-first first Monday is Jan 7 -> week 0
        assert_eq!(r[0][8], D::Int64(1)); // mode 6: Sun-first >=4 days -> week 1
        assert_eq!(r[0][9], D::Int64(53)); // mode 7: wraps to 2007's last week (2007 had 53 Mondays!)

        // DATE_FORMAT %D, %V/%X, %v/%x, %U/%u
        let r = query(
            &sql,
            &t,
            "SELECT DATE_FORMAT('2024-01-01', '%D'), DATE_FORMAT('2024-01-02', '%D'),
                    DATE_FORMAT('2024-01-03', '%D'), DATE_FORMAT('2024-01-11', '%D'),
                    DATE_FORMAT('2024-01-21', '%D'), DATE_FORMAT('2000-01-01', '%X %V'),
                    DATE_FORMAT('2008-12-31', '%x %v'), DATE_FORMAT('2008-12-31', '%Y %u')",
        )
        .await;
        assert_eq!(r[0][0], D::String("1st".into()));
        assert_eq!(r[0][1], D::String("2nd".into()));
        assert_eq!(r[0][2], D::String("3rd".into()));
        assert_eq!(r[0][3], D::String("11th".into()));
        assert_eq!(r[0][4], D::String("21st".into()));
        assert_eq!(r[0][5], D::String("1999 52".into()));
        assert_eq!(r[0][6], D::String("2009 01".into()));
        assert_eq!(r[0][7], D::String("2008 53".into()));

        // STR_TO_DATE %r, %D, %W, %a, %U/%u/%V/%v/%X/%x
        let r = query(
            &sql,
            &t,
            "SELECT STR_TO_DATE('May 1st, 2013', '%M %D, %Y'),
                    STR_TO_DATE('09:30:17 PM', '%r'),
                    STR_TO_DATE('200442 Monday', '%X%V %W'),
                    STR_TO_DATE('200442 Monday', '%x%v %W'),
                    STR_TO_DATE('2024 01 Sun', '%Y %U %a'),
                    STR_TO_DATE('2024 01 Mon', '%Y %u %a')",
        )
        .await;
        assert_eq!(r[0][0].to_string_lossy().unwrap(), "2013-05-01");
        assert_eq!(r[0][1], D::String("21:30:17".into()));
        assert_eq!(r[0][2].to_string_lossy().unwrap(), "2004-10-18");
        assert_eq!(r[0][3].to_string_lossy().unwrap(), "2004-10-11");
        assert_eq!(r[0][4].to_string_lossy().unwrap(), "2024-01-07");
        assert_eq!(r[0][5].to_string_lossy().unwrap(), "2024-01-01");

        // All 10 compound INTERVAL units (both `A TO B` and `Custom("A_B")` AST forms)
        let mk_iv = |val: &str, lead: Dtf, last: Option<Dtf>| Interval {
            value: Box::new(Expr::Value(sqlparser::ast::Value::SingleQuotedString(val.into()).into())),
            leading_field: Some(lead),
            leading_precision: None,
            last_field: last,
            fractional_seconds_precision: None,
        };
        let empty = RowScope::default();
        assert_eq!(eval_interval(&mk_iv("1 2", Dtf::Day, Some(Dtf::Hour)), &[], &empty).unwrap(), Some((0, (86400 + 7200) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("1 2:3", Dtf::Day, Some(Dtf::Minute)), &[], &empty).unwrap(), Some((0, (86400 + 7200 + 180) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("1 2:3:4", Dtf::Day, Some(Dtf::Second)), &[], &empty).unwrap(), Some((0, (86400 + 7200 + 184) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("1 2:3:4.5", Dtf::Day, Some(Dtf::Microsecond)), &[], &empty).unwrap(), Some((0, (86400 + 7200 + 184) * 1_000_000 + 500_000)));
        assert_eq!(eval_interval(&mk_iv("2:3", Dtf::Hour, Some(Dtf::Minute)), &[], &empty).unwrap(), Some((0, (7200 + 180) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("2:3:4", Dtf::Hour, Some(Dtf::Second)), &[], &empty).unwrap(), Some((0, (7200 + 184) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("2:3:4.000250", Dtf::Hour, Some(Dtf::Microsecond)), &[], &empty).unwrap(), Some((0, (7200 + 184) * 1_000_000 + 250)));
        assert_eq!(eval_interval(&mk_iv("3:4", Dtf::Minute, Some(Dtf::Second)), &[], &empty).unwrap(), Some((0, 184 * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("3:4.25", Dtf::Minute, Some(Dtf::Microsecond)), &[], &empty).unwrap(), Some((0, 184 * 1_000_000 + 250_000)));
        assert_eq!(eval_interval(&mk_iv("4.5", Dtf::Second, Some(Dtf::Microsecond)), &[], &empty).unwrap(), Some((0, 4_500_000)));
        assert_eq!(eval_interval(&mk_iv("-1 2:3:4", Dtf::Custom(sqlparser::ast::Ident::new("DAY_SECOND")), None), &[], &empty).unwrap(), Some((0, -(86400 + 7200 + 184) * 1_000_000)));
        assert_eq!(eval_interval(&mk_iv("1.999999", Dtf::Custom(sqlparser::ast::Ident::new("SECOND_MICROSECOND")), None), &[], &empty).unwrap(), Some((0, 1_999_999)));

        // Also test SQL `DAY TO SECOND` directly through SqlEngine
        let r = query(&sql, &t, "SELECT DATE_ADD('2024-01-01 00:00:00', INTERVAL '1 02:03:04' DAY TO SECOND)").await;
        assert_eq!(r[0][0].to_string_lossy().unwrap(), "2024-01-02 02:03:04");

        // UNIX_TIMESTAMP / FROM_UNIXTIME fractional & timezone helpers
        assert_eq!(eval_unix_timestamp(Some(&D::String("2024-01-01 00:00:00".into()))).unwrap(), D::Int64(1_704_067_200));
        assert_eq!(
            eval_unix_timestamp(Some(&D::String("2024-01-01 00:00:00.123456".into()))).unwrap(),
            D::Decimal(Decimal::from_str("1704067200.123456").unwrap())
        );
        // +08:00: local 2024-01-01 08:00:00 is UTC 2024-01-01 00:00:00 (1704067200)
        assert_eq!(
            eval_unix_timestamp_tz(Some(&D::String("2024-01-01 08:00:00".into())), 8 * 3600).unwrap(),
            D::Int64(1_704_067_200)
        );
        let fu = eval_from_unixtime_tz(&[D::Int64(1_704_067_200)], 8 * 3600).unwrap();
        assert_eq!(fu.to_string_lossy().unwrap(), "2024-01-01 08:00:00.000000");
        assert_eq!(parse_tz_offset_secs("Asia/Shanghai", None), Some(8 * 3600));
        assert_eq!(parse_tz_offset_secs("+05:30", None), Some(5 * 3600 + 1800));
        assert_eq!(parse_tz_offset_secs("not_a_tz", None), None);
    }

    #[tokio::test]
    async fn new_datetime_functions_end_to_end() {
        let (sql, t) = setup_sql().await;
        let r = query(
            &sql,
            &t,
            "SELECT TIMESTAMPADD(MINUTE, 1, '2003-01-02'),
                    TIMESTAMPADD(WEEK, 1, '2003-01-02'),
                    CONVERT_TZ('2024-01-15 12:00:00', 'UTC', 'Asia/Shanghai'),
                    CONVERT_TZ('2024-01-15 12:00:00', 'UTC', 'America/New_York'),
                    CONVERT_TZ('2024-07-15 12:00:00', 'UTC', 'America/New_York'),
                    CONVERT_TZ('2024-07-15 12:00:00', '+00:00', 'Europe/London'),
                    CONVERT_TZ('2024-01-15 12:00:00', 'UTC', 'Asia/Tokyo'),
                    CONVERT_TZ('2024-01-15 12:00:00', 'UTC', 'Invalid/Zone')",
        )
        .await;
        assert_eq!(r[0][0].to_string_lossy().unwrap(), "2003-01-02 00:01:00");
        assert_eq!(r[0][1].to_string_lossy().unwrap(), "2003-01-09");
        assert_eq!(r[0][2].to_string_lossy().unwrap(), "2024-01-15 20:00:00");
        assert_eq!(r[0][3].to_string_lossy().unwrap(), "2024-01-15 07:00:00"); // EST -05:00
        assert_eq!(r[0][4].to_string_lossy().unwrap(), "2024-07-15 08:00:00"); // EDT -04:00
        assert_eq!(r[0][5].to_string_lossy().unwrap(), "2024-07-15 13:00:00"); // BST +01:00
        assert_eq!(r[0][6].to_string_lossy().unwrap(), "2024-01-15 21:00:00");
        assert_eq!(r[0][7], D::Null);

        let r = query(
            &sql,
            &t,
            "SELECT TO_DAYS('2007-10-07'), FROM_DAYS(730669),
                    TO_SECONDS('2009-11-29 13:43:32'),
                    ADDTIME('2007-12-31 23:59:59.999999', '1 1:1:1.000002'),
                    SUBTIME('2007-12-31 23:59:59.999999', '1 1:1:1.000002'),
                    ADDTIME('01:00:00.999999', '02:00:00.999998'),
                    SUBTIME('01:00:00.999999', '02:00:00.999998'),
                    TIMEDIFF('2000-01-01 00:00:00', '2000-01-01 00:00:00.000001'),
                    TIMEDIFF('02:30:00', '01:00:00')",
        )
        .await;
        assert_eq!(r[0][0], D::Int64(733_321));
        assert_eq!(r[0][1].to_string_lossy().unwrap(), "2000-07-03");
        assert_eq!(r[0][2], D::Int64(63_426_721_412));
        assert_eq!(r[0][3].to_string_lossy().unwrap(), "2008-01-02 01:01:01.000001");
        assert_eq!(r[0][4].to_string_lossy().unwrap(), "2007-12-30 22:58:58.999997");
        assert_eq!(r[0][5], D::String("03:00:01.999997".into()));
        assert_eq!(r[0][6], D::String("-00:59:59.999999".into()));
        assert_eq!(r[0][7], D::String("-00:00:00.000001".into()));
        assert_eq!(r[0][8], D::String("01:30:00".into()));

        let r = query(
            &sql,
            &t,
            "SELECT TIMESTAMP('2003-12-31'), TIMESTAMP('2003-12-31 12:00:00', '12:00:00'),
                    YEARWEEK('1987-01-01'), WEEKOFYEAR('2008-02-20'),
                    DAYNAME('2007-02-03'), MONTHNAME('2008-02-03'),
                    MAKEDATE(2011, 31), MAKEDATE(2011, 366), MAKEDATE(2011, 0),
                    MAKETIME(12, 15, 30), MAKETIME(-12, 15, 30), MAKETIME(12, 60, 0),
                    TIME_FORMAT('100:00:00', '%H %k %h %I %l'),
                    TIME_FORMAT('22:23:00', '%H %k %h %I %l %i %s %p %r %T')",
        )
        .await;
        assert_eq!(r[0][0].to_string_lossy().unwrap(), "2003-12-31 00:00:00.000000");
        assert_eq!(r[0][1].to_string_lossy().unwrap(), "2004-01-01 00:00:00.000000");
        assert_eq!(r[0][2], D::Int64(198652));
        assert_eq!(r[0][3], D::Int64(8));
        assert_eq!(r[0][4], D::String("Saturday".into()));
        assert_eq!(r[0][5], D::String("February".into()));
        assert_eq!(r[0][6].to_string_lossy().unwrap(), "2011-01-31");
        assert_eq!(r[0][7].to_string_lossy().unwrap(), "2012-01-01");
        assert_eq!(r[0][8], D::Null);
        assert_eq!(r[0][9], D::String("12:15:30".into()));
        assert_eq!(r[0][10], D::String("-12:15:30".into()));
        assert_eq!(r[0][11], D::Null);
        assert_eq!(r[0][12], D::String("100 100 04 04 4".into()));
        assert_eq!(r[0][13], D::String("22 22 10 10 10 23 00 PM 10:23:00 PM 22:23:00".into()));
    }

    #[tokio::test]
    async fn new_uuid_crypto_string_numeric_network_json_functions() {
        let (sql, t) = setup_sql().await;

        // Verify FIPS-197 Appendix C.1 AES-128 block cipher test vector & NIST SP 800-38A CBC vector!
        for i in 0..256 {
            assert_eq!(AES_INV_SBOX[AES_SBOX[i] as usize], i as u8);
        }
        let nist_key: [u8; 16] = hex::decode("000102030405060708090a0b0c0d0e0f").unwrap().try_into().unwrap();
        let nist_pt: [u8; 16] = hex::decode("00112233445566778899aabbccddeeff").unwrap().try_into().unwrap();
        let nist_ct_exp: [u8; 16] = hex::decode("69c4e0d86a7b0430d8cdb78070b4c55a").unwrap().try_into().unwrap();
        let rks = aes128_expand_key(&nist_key);
        assert_eq!(aes128_encrypt_block(&nist_pt, &rks), nist_ct_exp);
        assert_eq!(aes128_decrypt_block(&nist_ct_exp, &rks), nist_pt);

        let cbc_key: [u8; 16] = hex::decode("2b7e151628aed2a6abf7158809cf4f3c").unwrap().try_into().unwrap();
        let cbc_iv: [u8; 16] = hex::decode("000102030405060708090a0b0c0d0e0f").unwrap().try_into().unwrap();
        let cbc_pt = hex::decode("6bc1bee22e409f96e93d7e117393172a").unwrap();
        let cbc_ct = aes128_encrypt_mysql(&cbc_pt, &cbc_key, Some(&cbc_iv));
        assert_eq!(hex::encode(&cbc_ct[..16]), "7649abac8119b246cee98e9b12e9197d");
        assert_eq!(aes128_decrypt_mysql(&cbc_ct, &cbc_key, Some(&cbc_iv)).unwrap(), cbc_pt);

        // UUID_TO_BIN / BIN_TO_UUID / IS_UUID + AES_ENCRYPT / AES_DECRYPT + RANDOM_BYTES via SQL
        let r = query(
            &sql,
            &t,
            "SELECT IS_UUID('6f9619ff-8b86-d011-b42d-00c04fc964ff'),
                    IS_UUID('{6f9619ff-8b86-d011-b42d-00c04fc964ff}'),
                    IS_UUID('6f9619ff8b86d011b42d00c04fc964ff'),
                    IS_UUID('not-a-uuid'),
                    IS_UUID(NULL),
                    HEX(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db', 1)),
                    BIN_TO_UUID(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db', 1), 1),
                    BIN_TO_UUID(UUID_TO_BIN('6ccd780c-baba-1026-9564-5b8c656024db')),
                    AES_DECRYPT(AES_ENCRYPT('hello world!', 'super_secret_key_longer_than_16_bytes'), 'super_secret_key_longer_than_16_bytes'),
                    AES_DECRYPT(AES_ENCRYPT('hello cbc!', 'mykey', '0123456789abcdef'), 'mykey', '0123456789abcdef'),
                    AES_DECRYPT(AES_ENCRYPT('secret', 'key1'), 'wrong_key'),
                    LENGTH(RANDOM_BYTES(32))",
        )
        .await;
        assert_eq!(r[0][0], D::Int64(1));
        assert_eq!(r[0][1], D::Int64(1));
        assert_eq!(r[0][2], D::Int64(1));
        assert_eq!(r[0][3], D::Int64(0));
        assert_eq!(r[0][4], D::Null);
        assert_eq!(r[0][5], D::String("1026BABA6CCD780C95645B8C656024DB".into()));
        assert_eq!(r[0][6], D::String("6ccd780c-baba-1026-9564-5b8c656024db".into()));
        assert_eq!(r[0][7], D::String("6ccd780c-baba-1026-9564-5b8c656024db".into()));
        assert_eq!(r[0][8], D::Bytes(bytes::Bytes::from_static(b"hello world!")));
        assert_eq!(r[0][9], D::Bytes(bytes::Bytes::from_static(b"hello cbc!")));
        assert_eq!(r[0][10], D::Null);
        assert_eq!(r[0][11], D::Int64(32));

        // RANDOM_BYTES out-of-range check
        assert!(sql.execute(&t, QueryRequestOpts::default(), "SELECT RANDOM_BYTES(0)", &[]).await.is_err());
        assert!(sql.execute(&t, QueryRequestOpts::default(), "SELECT RANDOM_BYTES(1025)", &[]).await.is_err());

        // String & Numeric functions
        let r = query(
            &sql,
            &t,
            "SELECT MID('Quadratically', 5, 6),
                    FORMAT(12332.123456, 4), FORMAT(12332.2, 0), FORMAT(12332.2, 2, 'de_DE'),
                    OCTET_LENGTH('text'), BIT_LENGTH('text'),
                    INSERT('Quadratic', 3, 4, 'What'), INSERT('Quadratic', -1, 4, 'What'), INSERT('Quadratic', 3, 100, 'What'),
                    BIN(12), OCT(12), CONV('a', 16, 2), CONV('6E', 18, 8), CONV(-17, 10, -18),
                    BIT_COUNT(29), BIT_COUNT(b'101010'), COT(12)",
        )
        .await;
        assert_eq!(r[0][0], D::String("ratica".into()));
        assert_eq!(r[0][1], D::String("12,332.1235".into()));
        assert_eq!(r[0][2], D::String("12,332".into()));
        assert_eq!(r[0][3], D::String("12.332,20".into()));
        assert_eq!(r[0][4], D::Int64(4));
        assert_eq!(r[0][5], D::Int64(32));
        assert_eq!(r[0][6], D::String("QuWhattic".into()));
        assert_eq!(r[0][7], D::String("Quadratic".into()));
        assert_eq!(r[0][8], D::String("QuWhat".into()));
        assert_eq!(r[0][9], D::String("1100".into()));
        assert_eq!(r[0][10], D::String("14".into()));
        assert_eq!(r[0][11], D::String("1010".into()));
        assert_eq!(r[0][12], D::String("172".into()));
        assert_eq!(r[0][13], D::String("-H".into()));
        assert_eq!(r[0][14], D::Int64(4));
        assert_eq!(r[0][15], D::Int64(3));
        assert!((r[0][16].as_f64().unwrap() - (-1.5726734063976893)).abs() < 1e-12);

        // Network functions
        let r = query(
            &sql,
            &t,
            "SELECT INET_ATON('10.0.5.9'), INET_ATON('127.1'), INET_NTOA(167773449),
                    HEX(INET6_ATON('fdfe::5a55:caff:fefa:9089')),
                    INET6_NTOA(INET6_ATON('fdfe::5a55:caff:fefa:9089')),
                    INET6_NTOA(INET6_ATON('10.0.5.9')),
                    IS_IPV4('10.0.5.9'), IS_IPV4('10.0.5.256'), IS_IPV4('::1'),
                    IS_IPV6('::1'), IS_IPV6('10.0.5.9'),
                    IS_IPV4_COMPAT(INET6_ATON('::10.0.5.9')), IS_IPV4_COMPAT(INET6_ATON('::ffff:10.0.5.9')),
                    IS_IPV4_MAPPED(INET6_ATON('::ffff:10.0.5.9')), IS_IPV4_MAPPED(INET6_ATON('::10.0.5.9'))",
        )
        .await;
        assert_eq!(r[0][0], D::Int64(167_773_449));
        assert_eq!(r[0][1], D::Int64(2_130_706_433));
        assert_eq!(r[0][2], D::String("10.0.5.9".into()));
        assert_eq!(r[0][3], D::String("FDFE0000000000005A55CAFFFEFA9089".into()));
        assert_eq!(r[0][4], D::String("fdfe::5a55:caff:fefa:9089".into()));
        assert_eq!(r[0][5], D::String("10.0.5.9".into()));
        assert_eq!(r[0][6], D::Int64(1));
        assert_eq!(r[0][7], D::Int64(0));
        assert_eq!(r[0][8], D::Int64(0));
        assert_eq!(r[0][9], D::Int64(1));
        assert_eq!(r[0][10], D::Int64(0));
        assert_eq!(r[0][11], D::Int64(1));
        assert_eq!(r[0][12], D::Int64(0));
        assert_eq!(r[0][13], D::Int64(1));
        assert_eq!(r[0][14], D::Int64(0));

        // JSON_ARRAY_INSERT & JSON_STORAGE_SIZE (work immediately via SQL!)
        let r = query(
            &sql,
            &t,
            r#"SELECT JSON_ARRAY_INSERT('["a", {"b": [1, 2]}, [3, 4]]', '$[1]', 'x'),
                      JSON_ARRAY_INSERT('["a", {"b": [1, 2]}, [3, 4]]', '$[100]', 'x'),
                      JSON_ARRAY_INSERT('["a", {"b": [1, 2]}, [3, 4]]', '$[1].b[0]', 'x'),
                      JSON_ARRAY_INSERT('["a", {"b": [1, 2]}, [3, 4]]', '$[0]', 'x', '$[2][1]', 'y'),
                      JSON_STORAGE_SIZE('{"a": 1, "b": [2, 3]}') > 0,
                      JSON_STORAGE_SIZE(NULL)"#,
        )
        .await;
        assert_eq!(r[0][0].to_string_lossy().unwrap(), r#"["a","x",{"b":[1,2]},[3,4]]"#);
        assert_eq!(r[0][1].to_string_lossy().unwrap(), r#"["a",{"b":[1,2]},[3,4],"x"]"#);
        assert_eq!(r[0][2].to_string_lossy().unwrap(), r#"["a",{"b":["x",1,2]},[3,4]]"#);
        assert_eq!(r[0][3].to_string_lossy().unwrap(), r#"["x","a",{"b":[1,2]},[3,4]]"#);
        assert_eq!(r[0][4], D::Bool(true));
        assert_eq!(r[0][5], D::Null);
    }

    #[tokio::test]
    async fn native_datum_time_column_functions_and_window_range() {
        let (sql, t) = setup_sql().await;
        sql.execute(
            &t,
            QueryRequestOpts::default(),
            "CREATE TABLE t_sched (id INT PRIMARY KEY, tm TIME(6), v INT)",
            &[],
        )
        .await
        .unwrap();
        sql.execute(
            &t,
            QueryRequestOpts::default(),
            "INSERT INTO t_sched VALUES (1, '01:30:15.123456', 10), (2, '02:00:00', 20), (3, '04:00:00', 30)",
            &[],
        )
        .await
        .unwrap();
        let r = query(
            &sql,
            &t,
            "SELECT tm,
                    TIME_FORMAT(tm, '%H:%i:%s'),
                    TIME_TO_SEC(tm),
                    SEC_TO_TIME(TIME_TO_SEC(tm)),
                    ADDTIME(tm, '01:00:00'),
                    SUBTIME(tm, '00:30:15.123456'),
                    TIMEDIFF(tm, '01:00:00'),
                    HOUR(tm), MINUTE(tm), SECOND(tm), MICROSECOND(tm),
                    TIMESTAMP('2025-01-01', tm),
                    TIME(tm)
             FROM t_sched WHERE id = 1",
        )
        .await;
        assert_eq!(r[0][0], D::Time(5_415_123_456));
        assert_eq!(r[0][1], D::String("01:30:15".into()));
        assert_eq!(r[0][2], D::Int64(5_415));
        assert_eq!(r[0][3], D::String("01:30:15".into()));
        assert_eq!(r[0][4], D::Time(9_015_123_456));
        assert_eq!(r[0][5], D::Time(3_600_000_000));
        assert_eq!(r[0][6], D::Time(1_815_123_456));
        assert_eq!(r[0][7], D::Int64(1));
        assert_eq!(r[0][8], D::Int64(30));
        assert_eq!(r[0][9], D::Int64(15));
        assert_eq!(r[0][10], D::Int64(123_456));
        assert_eq!(r[0][11].to_string_lossy().unwrap(), "2025-01-01 01:30:15.123456");
        assert_eq!(r[0][12], D::Time(5_415_123_456));

        // Window RANGE BETWEEN INTERVAL over native Datum::Time column
        let w = query(
            &sql,
            &t,
            "SELECT id, SUM(v) OVER (ORDER BY tm RANGE BETWEEN INTERVAL 1 HOUR PRECEDING AND CURRENT ROW)
             FROM t_sched ORDER BY id",
        )
        .await;
        assert_eq!(w, vec![
            vec![D::Int64(1), D::Int64(10)],
            vec![D::Int64(2), D::Int64(30)],
            vec![D::Int64(3), D::Int64(30)],
        ]);
    }
}
