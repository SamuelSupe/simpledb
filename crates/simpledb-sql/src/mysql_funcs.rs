//! Extended MySQL 8.4 scalar functions: Date/Time, Interval, String, Regexp, Math, Hash, Utility, and JSON.
use crate::expr::{self, RowScope, cmp_datum_collation, eval_expr, pair_col};
use base64::Engine as _;
use chrono::{DateTime, Datelike, NaiveDate, NaiveDateTime, NaiveTime, Timelike, Utc};
use rand::Rng;
use rand::rngs::StdRng;
use rand::SeedableRng;
use rust_decimal::Decimal;
use serde_json::Value as Jv;
use sha2::Digest;
use simpledb_common::jsonb::Jsonb;
use simpledb_common::types::{days_since_epoch, parse_timestamp_str};
use simpledb_common::{Collation, DataType as DT, Datum as D, DbError, DbResult};
use sqlparser::ast::{DateTimeField as Dtf, Expr, Interval};

const MAX_STR_BYTES: usize = 16 << 20;
const MAX_REGEX_PAT_BYTES: usize = 64 << 10;
const MAX_JSON_MERGE_DEPTH: usize = 128;
const MAX_JSON_MERGE_NODES: usize = 100_000;
const DAY_US: i64 = 86_400_000_000;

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

/// Parses `TIME` strings (`[-]HHH:MM:SS[.f]`) into signed microseconds.
pub(crate) fn parse_time_micros(s: &str) -> DbResult<i64> {
    let t = s.trim();
    let (neg, rest) = if let Some(r) = t.strip_prefix('-') { (true, r) } else { (false, t) };
    let parts: Vec<&str> = rest.split(':').collect();
    if parts.len() < 2 || parts.len() > 3 {
        return Err(typ(format!("invalid TIME '{s}'")));
    }
    let h: i64 = parts[0].parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
    let m: i64 = parts[1].parse().map_err(|_| typ(format!("invalid TIME '{s}'")))?;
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
    if !(0..=838).contains(&h) || !(0..60).contains(&m) || !(0..60).contains(&sec) {
        return Err(oor(format!("TIME '{s}' out of range")));
    }
    let total = (h * 3600 + m * 60 + sec) * 1_000_000 + frac_us;
    Ok(if neg { -total } else { total })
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

/// Evaluates an `INTERVAL` expression into `(months, micros)`.
pub(crate) fn eval_interval(iv: &Interval, row: &[D], scope: &RowScope) -> DbResult<Option<(i32, i64)>> {
    let v = eval_expr(&iv.value, row, scope)?;
    if v.is_null() { return Ok(None); }
    let unit = iv.leading_field.as_ref().ok_or_else(|| sem("INTERVAL missing unit"))?;
    // Handle string compound intervals like `'1 02:03:04'` or simple numeric values
    let parse_num = |d: &D| -> DbResult<i64> {
        d.as_i64().ok_or_else(|| typ(format!("invalid INTERVAL value {d:?}")))
    };
    let (months, micros): (i32, i64) = match (unit, &iv.last_field) {
        (Dtf::Year, Some(Dtf::Month)) => {
            let s = d_str(&v);
            let (neg, rest) = s.trim().strip_prefix('-').map_or((false, s.trim()), |r| (true, r));
            let parts: Vec<&str> = rest.split(['-', ' ']).filter(|p| !p.is_empty()).collect();
            let (y, m) = match parts.as_slice() {
                [y, m] => (y.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?, m.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?),
                [m] => (0, m.parse::<i32>().map_err(|_| typ("invalid YEAR_MONTH interval"))?),
                _ => return Err(typ("invalid YEAR_MONTH interval")),
            };
            if y < 0 || m < 0 { return Err(typ("invalid YEAR_MONTH interval")); }
            let tot = y.checked_mul(12).and_then(|x| x.checked_add(m)).ok_or_else(|| oor("interval overflow"))?;
            let signed = if neg { tot.checked_neg().ok_or_else(|| oor("interval overflow"))? } else { tot };
            (signed, 0)
        }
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
    // Allow extracting HOUR/MINUTE/SECOND/MICROSECOND from TIME strings too
    if let D::String(s) = d && !s.contains('-') && s.contains(':') {
        let us = parse_time_micros(s)?;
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

/// Evaluates special-syntax functions whose arguments include raw AST nodes (`INTERVAL` or unit keywords).
pub(crate) fn try_eval_special_fn(name: &str, ae: &[&Expr], row: &[D], scope: &RowScope) -> Option<DbResult<D>> {
    match name {
        "DATE_ADD" | "ADDDATE" | "DATE_SUB" | "SUBDATE" => Some((|| {
            if ae.len() != 2 { return Err(sem(format!("{name} requires 2 arguments"))); }
            let base = eval_expr(ae[0], row, scope)?;
            if base.is_null() { return Ok(D::Null); }
            let sub = matches!(name, "DATE_SUB" | "SUBDATE");
            if let Expr::Interval(iv) = ae[1] {
                let Some((m, u)) = eval_interval(iv, row, scope)? else { return Ok(D::Null); };
                add_interval_to_datum(&base, m, u, sub)
            } else {
                // ADDDATE(d, days) / SUBDATE(d, days)
                let dv = eval_expr(ae[1], row, scope)?;
                if dv.is_null() { return Ok(D::Null); }
                let days = dv.as_i64().ok_or_else(|| typ(format!("{name} second argument must be INTERVAL or integer days")))?;
                let us = days.checked_mul(DAY_US).ok_or_else(|| oor("date overflow"))?;
                add_interval_to_datum(&base, 0, us, sub)
            }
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

fn format_mysql_datetime(ndt: NaiveDateTime, fmt: &str) -> DbResult<String> {
    chk_len(fmt.len(), "DATE_FORMAT")?;
    let mut out = String::with_capacity(fmt.len().min(4096) + 16);
    let mut cs = fmt.chars();
    const MONTHS: [&str; 12] = ["January","February","March","April","May","June","July","August","September","October","November","December"];
    const MONTHS_SHORT: [&str; 12] = ["Jan","Feb","Mar","Apr","May","Jun","Jul","Aug","Sep","Oct","Nov","Dec"];
    const DAYS: [&str; 7] = ["Sunday","Monday","Tuesday","Wednesday","Thursday","Friday","Saturday"];
    const DAYS_SHORT: [&str; 7] = ["Sun","Mon","Tue","Wed","Thu","Fri","Sat"];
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
            'u' => out.push_str(&format!("{:02}", ndt.iso_week().week())),
            'U' => out.push_str(&format!("{:02}", ndt.format("%U"))),
            '%' => out.push('%'),
            other => out.push(other),
        }
    }
    chk_len(out.len(), "DATE_FORMAT")?;
    Ok(out)
}

fn mysql_fmt_to_chrono(fmt: &str) -> (String, bool, bool) {
    let (mut out, mut has_date, mut has_time) = (String::with_capacity(fmt.len() + 8), false, false);
    let mut cs = fmt.chars();
    while let Some(c) = cs.next() {
        if c != '%' { out.push(c); continue; }
        let Some(s) = cs.next() else { out.push('%'); break; };
        match s {
            'Y' => { has_date = true; out.push_str("%Y"); }
            'y' => { has_date = true; out.push_str("%y"); }
            'm' | 'c' => { has_date = true; out.push_str("%m"); }
            'M' => { has_date = true; out.push_str("%B"); }
            'b' => { has_date = true; out.push_str("%b"); }
            'd' | 'e' => { has_date = true; out.push_str("%d"); }
            'j' => { has_date = true; out.push_str("%j"); }
            'H' | 'k' => { has_time = true; out.push_str("%H"); }
            'h' | 'I' | 'l' => { has_time = true; out.push_str("%I"); }
            'i' => { has_time = true; out.push_str("%M"); }
            'S' | 's' => { has_time = true; out.push_str("%S"); }
            'f' => { has_time = true; out.push_str("%6f"); }
            'p' => { has_time = true; out.push_str("%p"); }
            'T' => { has_time = true; out.push_str("%H:%M:%S"); }
            '%' => out.push_str("%%"),
            other => out.push(other),
        }
    }
    (out, has_date, has_time)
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
            let dt = DateTime::<Utc>::from_timestamp_micros(stmt_micros()).ok_or_else(|| oor("timestamp overflow"))?;
            Ok(D::Date(days_since_epoch(dt.date_naive())))
        }
        "CURTIME" | "CURRENT_TIME" | "UTC_TIME" => {
            let p = match args { [] => 0u8, [D::Int64(x @ 0..=6)] => *x as u8, _ => return Err(sem(format!("{n} precision must be 0..6"))) };
            let dt = DateTime::<Utc>::from_timestamp_micros(stmt_micros()).ok_or_else(|| oor("timestamp overflow"))?;
            let t = dt.time();
            let us = (t.num_seconds_from_midnight() as i64) * 1_000_000 + (t.nanosecond() / 1000) as i64;
            Ok(D::String(format_time_micros(us, Some(p))))
        }
        "LOCALTIME" | "LOCALTIMESTAMP" => {
            let p = match args { [] => 0u32, [D::Int64(x @ 0..=6)] => *x as u32, _ => return Err(sem(format!("{n} precision must be 0..6"))) };
            let u = 10_i64.pow(6 - p);
            Ok(D::Timestamp(stmt_micros() / u * u))
        }
        "SYSDATE" => {
            let p = match args { [] => 0u32, [D::Int64(x @ 0..=6)] => *x as u32, _ => return Err(sem("SYSDATE precision must be 0..6")) };
            let u = 10_i64.pow(6 - p);
            Ok(D::Timestamp(Utc::now().timestamp_micros() / u * u))
        }
        "FROM_UNIXTIME" => {
            req(1)?;
            if args[0].is_null() || args.get(1).is_some_and(D::is_null) { return Ok(D::Null); }
            let secs_f = args[0].as_f64().ok_or_else(|| typ("FROM_UNIXTIME expects numeric timestamp"))?;
            if !secs_f.is_finite() || secs_f < 0.0 || secs_f > 253_402_300_799.999_999 { return Ok(D::Null); }
            let us = (secs_f * 1_000_000.0).round() as i64;
            let dt = DateTime::<Utc>::from_timestamp_micros(us).ok_or_else(|| oor("FROM_UNIXTIME out of range"))?;
            if let Some(fmt) = args.get(1) {
                Ok(D::String(format_mysql_datetime(dt.naive_utc(), &d_str(fmt))?))
            } else {
                Ok(D::Timestamp(us))
            }
        }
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
            let (cfmt, has_date, has_time) = mysql_fmt_to_chrono(&fmt);
            if has_date && has_time {
                Ok(NaiveDateTime::parse_from_str(s.trim(), &cfmt)
                    .map(|ndt| D::Timestamp(ndt.and_utc().timestamp_micros())).unwrap_or(D::Null))
            } else if has_date {
                Ok(NaiveDate::parse_from_str(s.trim(), &cfmt)
                    .map(|nd| D::Date(days_since_epoch(nd))).unwrap_or(D::Null))
            } else if has_time {
                Ok(NaiveTime::parse_from_str(s.trim(), &cfmt)
                    .map(|nt| {
                        let us = (nt.num_seconds_from_midnight() as i64) * 1_000_000 + (nt.nanosecond() / 1000) as i64;
                        D::String(format_time_micros(us, None))
                    }).unwrap_or(D::Null))
            } else {
                Ok(D::Null)
            }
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
            if let D::String(s) = &args[0] && !s.contains('-') && s.contains(':') {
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
        "DAY" | "DAYOFMONTH" => unary_dt(|ndt| D::Int64(ndt.day() as i64)),
        "DAYOFWEEK" => unary_dt(|ndt| D::Int64(ndt.weekday().num_days_from_sunday() as i64 + 1)),
        "DAYOFYEAR" => unary_dt(|ndt| D::Int64(ndt.ordinal() as i64)),
        "WEEKDAY" => unary_dt(|ndt| D::Int64(ndt.weekday().num_days_from_monday() as i64)),
        "WEEK" => {
            req(1)?;
            let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
            let mode = args.get(1).and_then(D::as_i64).unwrap_or(0);
            let w = if mode & 1 != 0 { ndt.iso_week().week() as i64 } else { ndt.format("%U").to_string().parse::<i64>().unwrap_or(0) };
            Ok(D::Int64(w))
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
            let us = if let D::String(s) = &args[0] && s.contains(':') && !s.contains(' ') && !s.contains('T') {
                parse_time_micros(s)?
            } else {
                let Some((ndt, _)) = datum_to_naive_dt(&args[0])? else { return Ok(D::Null); };
                (ndt.time().num_seconds_from_midnight() as i64) * 1_000_000
            };
            Ok(D::Int64(us / 1_000_000))
        }
        "SEC_TO_TIME" => {
            req(1)?;
            if args[0].is_null() { return Ok(D::Null); }
            let s = args[0].as_f64().ok_or_else(|| typ("SEC_TO_TIME expects numeric"))?;
            if !s.is_finite() || s.abs() > 3_020_399.999_999 {
                return Err(oor("SEC_TO_TIME out of range"));
            }
            Ok(D::String(format_time_micros((s * 1_000_000.0).round() as i64, None)))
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
            if target < 0 { return Ok(D::Null); }
            let target = target as usize;
            chk_len(target.saturating_mul(4), n)?;
            let cs: Vec<char> = s.chars().collect();
            if cs.len() >= target { return Ok(D::String(cs[..target].iter().collect())); }
            if pad.is_empty() { return Ok(D::String(String::new())); }
            let pcs: Vec<char> = pad.chars().collect();
            let need = target - cs.len();
            let fill: String = (0..need).map(|i| pcs[i % pcs.len()]).collect();
            let out = if n == "LPAD" { format!("{fill}{s}") } else { format!("{s}{fill}") };
            chk_len(out.len(), n)?;
            Ok(D::String(out))
        }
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
            let (s, pat, repl) = (d_str(&args[0]), d_str(&args[1]), d_str(&args[2]));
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
                None => rand::rng().random::<f64>(),
                Some(D::Null) => rand::rng().random::<f64>(),
                Some(v) => {
                    let seed = v.as_i64().unwrap_or(0) as u64;
                    let mut rng = StdRng::seed_from_u64(seed);
                    rng.random::<f64>()
                }
            };
            Ok(D::Float64(val))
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

        // ===== Context & Utility =====
        "UUID" => Ok(D::String(uuid::Uuid::new_v4().to_string())),
        "DATABASE" | "SCHEMA" => {
            let db = crate::qos::CURRENT_DATABASE.try_with(Clone::clone).unwrap_or_else(|_| simpledb_common::DEFAULT_DATABASE.into());
            Ok(D::String(db))
        }
        "LAST_INSERT_ID" => {
            if let Some(v) = args.first() {
                if v.is_null() { return Ok(D::Null); }
                let id = v.as_i64().and_then(|x| u64::try_from(x).ok()).ok_or_else(|| typ("LAST_INSERT_ID expects non-negative integer"))?;
                crate::session::set_last_insert_id(id);
                Ok(D::UInt64(id))
            } else {
                Ok(D::UInt64(crate::session::get_last_insert_id()))
            }
        }

        // ===== Extended JSON (P2) =====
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
