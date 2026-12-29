use crate::error::{DbError, DbResult};
use chrono::{DateTime, Datelike, LocalResult, NaiveDateTime, Offset, TimeZone, Timelike, Utc};
use chrono_tz::Tz;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::HashMap;
use std::sync::OnceLock;

/// MySQL session / expression timezone specification.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize)]
pub enum TimeZoneSpec {
    /// UTC (`UTC`, `GMT`, `Etc/UTC`, `+00:00`).
    #[default]
    Utc,
    /// Host/OS system timezone (`SYSTEM`), resolved via `iana_time_zone::get_timezone()`
    /// (falling back to UTC only when OS timezone lookup fails).
    System,
    /// Fixed offset from UTC in seconds (MySQL valid range: `-13:59..=+14:00`).
    FixedOffset(i32),
    /// Named IANA timezone (e.g. `Asia/Shanghai`, `America/New_York`, `Africa/Cairo`, `Etc/GMT+8`).
    Iana(String),
}

#[derive(Deserialize)]
enum TimeZoneSpecWire {
    Utc,
    System,
    FixedOffset(i32),
    Iana(String),
}

impl<'de> Deserialize<'de> for TimeZoneSpec {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match TimeZoneSpecWire::deserialize(deserializer)? {
            TimeZoneSpecWire::Utc => Ok(Self::Utc),
            TimeZoneSpecWire::System => Ok(Self::System),
            TimeZoneSpecWire::FixedOffset(secs) => {
                if !(-50_340..=50_400).contains(&secs) {
                    return Err(serde::de::Error::custom(format!(
                        "timezone offset {secs} out of MySQL range (-50340..=50400)"
                    )));
                }
                Ok(if secs == 0 {
                    Self::Utc
                } else {
                    Self::FixedOffset(secs)
                })
            }
            TimeZoneSpecWire::Iana(name) => {
                let tz = lookup_iana_tz(&name).ok_or_else(|| {
                    serde::de::Error::custom(format!("unknown IANA timezone '{name}'"))
                })?;
                Ok(Self::Iana(tz.name().to_owned()))
            }
        }
    }
}

/// Case-insensitive O(1) lookup table over all ~597 IANA timezones built into `chrono-tz`.
fn iana_insensitive_map() -> &'static HashMap<String, Tz> {
    static MAP: OnceLock<HashMap<String, Tz>> = OnceLock::new();
    MAP.get_or_init(|| {
        let mut m = HashMap::with_capacity(chrono_tz::TZ_VARIANTS.len());
        for &tz in &chrono_tz::TZ_VARIANTS {
            m.insert(tz.name().to_ascii_lowercase(), tz);
        }
        m
    })
}

/// Look up any IANA timezone name case-insensitively across the complete `chrono-tz` database.
#[inline]
fn lookup_iana_tz(name: &str) -> Option<Tz> {
    if let Ok(tz) = name.parse::<Tz>() {
        return Some(tz);
    }
    iana_insensitive_map()
        .get(&name.to_ascii_lowercase())
        .copied()
}

/// Resolve the OS/container system timezone via `TZ` (if valid IANA) or `iana_time_zone::get_timezone()`.
/// Returns `None` (falling back to UTC) ONLY when the OS query fails or yields an unrecognized zone.
fn resolve_system_tz() -> Option<Tz> {
    static SYSTEM_TZ: OnceLock<Option<Tz>> = OnceLock::new();
    *SYSTEM_TZ.get_or_init(|| {
        if let Ok(tz_env) = std::env::var("TZ") {
            let trimmed = tz_env.trim().trim_start_matches(':');
            if !trimmed.is_empty()
                && let Some(tz) = lookup_iana_tz(trimmed)
            {
                return Some(tz);
            }
        }
        iana_time_zone::get_timezone()
            .ok()
            .and_then(|name| lookup_iana_tz(name.trim()))
    })
}

/// Canonical IANA name of the host/OS system timezone if detected, or `None` if UTC fallback is used.
pub fn system_time_zone_name() -> Option<&'static str> {
    resolve_system_tz().map(Tz::name)
}

/// Parse an offset suffix `[+|-]H:MM` / `[+|-]HH:MM` or (when `allow_bare_hour`) `[+|-]H` / `[+|-]HH`.
fn parse_signed_offset(s: &str, allow_bare_hour: bool) -> Option<TimeZoneSpec> {
    let first = s.as_bytes().first().copied()?;
    if first != b'+' && first != b'-' {
        return None;
    }
    let neg = first == b'-';
    let rest = &s[1..];
    let (h, m) = if let Some((hs, ms)) = rest.split_once(':') {
        if !(1..=2).contains(&hs.len())
            || ms.len() != 2
            || !hs.bytes().all(|b| b.is_ascii_digit())
            || !ms.bytes().all(|b| b.is_ascii_digit())
        {
            return None;
        }
        (hs.parse::<i32>().ok()?, ms.parse::<i32>().ok()?)
    } else if allow_bare_hour
        && (1..=2).contains(&rest.len())
        && rest.bytes().all(|b| b.is_ascii_digit())
    {
        (rest.parse::<i32>().ok()?, 0)
    } else {
        return None;
    };
    if m >= 60 {
        return None;
    }
    let total = h * 3600 + m * 60;
    let signed = if neg { -total } else { total };
    // MySQL offset bounds: -13:59 (-50340s) ..= +14:00 (+50400s), and rejects `-00:00` / `-0`.
    if (neg && total == 0) || !(-50_340..=50_400).contains(&signed) {
        return None;
    }
    Some(if signed == 0 {
        TimeZoneSpec::Utc
    } else {
        TimeZoneSpec::FixedOffset(signed)
    })
}

/// Strictly parse a MySQL timezone specification (`SYSTEM`, `UTC`, `GMT`, `±HH:MM`, `UTC±H[:MM]`,
/// `GMT±H[:MM]`, or any of the ~597 IANA timezone names case-insensitively).
/// Returns `DbError::UnknownTimeZone` (MySQL errno `1298 / HY000`) on invalid inputs.
pub fn parse_time_zone(raw: &str) -> DbResult<TimeZoneSpec> {
    let s = raw.trim().trim_matches(['\'', '"']);
    if s.is_empty() {
        return Err(DbError::UnknownTimeZone(raw.to_owned()));
    }
    if s.eq_ignore_ascii_case("SYSTEM") {
        return Ok(TimeZoneSpec::System);
    }
    if s.eq_ignore_ascii_case("UTC")
        || s.eq_ignore_ascii_case("Etc/UTC")
        || s.eq_ignore_ascii_case("GMT")
        || s.eq_ignore_ascii_case("Z")
    {
        return Ok(TimeZoneSpec::Utc);
    }
    // Numeric offset: `[+|-]H:MM` or `[+|-]HH:MM` within MySQL range `-13:59..=+14:00`
    if matches!(s.as_bytes().first(), Some(b'+' | b'-')) {
        return parse_signed_offset(s, false)
            .ok_or_else(|| DbError::UnknownTimeZone(raw.to_owned()));
    }
    // Offset aliases: `UTC+8`, `UTC-5`, `UTC+05:30`, `GMT+8`, `GMT-5`, `GMT+05:30`
    if s.len() > 3
        && (s[..3].eq_ignore_ascii_case("UTC") || s[..3].eq_ignore_ascii_case("GMT"))
        && matches!(s.as_bytes()[3], b'+' | b'-')
    {
        return parse_signed_offset(&s[3..], true)
            .ok_or_else(|| DbError::UnknownTimeZone(raw.to_owned()));
    }
    // Full IANA timezone database (~597 zones, case-insensitive, preserving canonical name incl. `Etc/GMT±N`)
    if let Some(tz) = lookup_iana_tz(s) {
        return Ok(TimeZoneSpec::Iana(tz.name().to_owned()));
    }
    Err(DbError::UnknownTimeZone(raw.to_owned()))
}

#[inline]
fn tz_offset_secs_at_utc(tz: Tz, utc_micros: i64) -> i32 {
    let dt_utc = DateTime::<Utc>::from_timestamp_micros(utc_micros).unwrap_or_else(|| {
        if utc_micros < 0 {
            DateTime::<Utc>::MIN_UTC
        } else {
            DateTime::<Utc>::MAX_UTC
        }
    });
    tz.offset_from_utc_datetime(&dt_utc.naive_utc())
        .fix()
        .local_minus_utc()
}

/// Convert wall-clock local microseconds to UTC epoch microseconds for an IANA `Tz`:
/// - `Single(dt)` -> exact UTC instant.
/// - `Ambiguous(earliest, _)` -> first occurrence (DST before fall-back), matching MySQL.
/// - `None` (spring-forward gap, e.g. `2024-03-10 02:30:00 America/New_York`) -> clamps to the
///   exact transition instant (`2024-03-10 07:00:00 UTC` / `03:00:00 EDT`), matching MySQL.
fn tz_local_to_utc_micros(tz: Tz, local_micros: i64) -> i64 {
    let Some(naive_dt) = DateTime::<Utc>::from_timestamp_micros(local_micros).map(|d| d.naive_utc())
    else {
        return local_micros;
    };
    match tz.from_local_datetime(&naive_dt) {
        LocalResult::Single(dt) => dt.timestamp_micros(),
        LocalResult::Ambiguous(earliest, _) => earliest.timestamp_micros(),
        LocalResult::None => {
            // Binary search UTC seconds in [local_secs - 24h, local_secs + 24h] for the exact
            // spring-forward transition instant T where T + offset(T) >= local_secs.
            let local_secs = local_micros.div_euclid(1_000_000);
            let mut lo = local_secs.saturating_sub(86_400);
            let mut hi = local_secs.saturating_add(86_400);
            while lo < hi {
                let mid = lo + (hi - lo) / 2;
                let off = i64::from(tz_offset_secs_at_utc(tz, mid.saturating_mul(1_000_000)));
                if mid.saturating_add(off) >= local_secs {
                    hi = mid;
                } else {
                    lo = mid + 1;
                }
            }
            lo.saturating_mul(1_000_000)
        }
    }
}

impl TimeZoneSpec {
    pub fn parse(raw: &str) -> DbResult<Self> {
        parse_time_zone(raw)
    }

    #[inline]
    fn resolve_tz(&self) -> DbResult<Option<Tz>> {
        match self {
            Self::Utc | Self::FixedOffset(_) => Ok(None),
            Self::System => Ok(resolve_system_tz()),
            Self::Iana(name) => lookup_iana_tz(name)
                .map(Some)
                .ok_or_else(|| DbError::UnknownTimeZone(name.clone())),
        }
    }

    /// Fallible UTC offset lookup in seconds at the given UTC epoch microseconds.
    /// Returns `Err(DbError::UnknownTimeZone)` if an `Iana` variant holds an unrecognized zone name.
    pub fn try_offset_secs_at_utc(&self, utc_micros: i64) -> DbResult<i32> {
        match self {
            Self::Utc => Ok(0),
            Self::FixedOffset(secs) => Ok(*secs),
            Self::System => Ok(resolve_system_tz().map_or(0, |tz| tz_offset_secs_at_utc(tz, utc_micros))),
            Self::Iana(name) => {
                let tz = lookup_iana_tz(name)
                    .ok_or_else(|| DbError::UnknownTimeZone(name.clone()))?;
                Ok(tz_offset_secs_at_utc(tz, utc_micros))
            }
        }
    }

    /// UTC offset in seconds at the given UTC epoch microseconds.
    /// Panics if `TimeZoneSpec::Iana` was constructed manually with an invalid IANA zone name
    /// (never silently falls back to `0`).
    pub fn offset_secs_at_utc(&self, utc_micros: i64) -> i32 {
        self.try_offset_secs_at_utc(utc_micros)
            .expect("TimeZoneSpec::Iana must contain a valid IANA timezone name")
    }

    /// Fallible UTC-to-local wall-clock conversion.
    #[inline]
    pub fn try_utc_to_local_micros(&self, utc_micros: i64) -> DbResult<i64> {
        let off_us = i64::from(self.try_offset_secs_at_utc(utc_micros)?) * 1_000_000;
        Ok(utc_micros.saturating_add(off_us))
    }

    /// Convert UTC epoch microseconds to wall-clock local microseconds (as if represented on UTC epoch).
    #[inline]
    pub fn utc_to_local_micros(&self, utc_micros: i64) -> i64 {
        let off_us = i64::from(self.offset_secs_at_utc(utc_micros)) * 1_000_000;
        utc_micros.saturating_add(off_us)
    }

    /// Fallible local-to-UTC conversion with exact IANA DST transitions & MySQL gap clamping.
    #[inline]
    pub fn try_local_to_utc_micros(&self, local_micros: i64) -> DbResult<i64> {
        match self {
            Self::Utc => Ok(local_micros),
            Self::FixedOffset(secs) => Ok(local_micros.saturating_sub(i64::from(*secs) * 1_000_000)),
            Self::System | Self::Iana(_) => Ok(match self.resolve_tz()? {
                Some(tz) => tz_local_to_utc_micros(tz, local_micros),
                None => local_micros,
            }),
        }
    }

    /// Convert wall-clock local microseconds (represented on UTC epoch) to UTC epoch microseconds.
    /// Panics if `TimeZoneSpec::Iana` was constructed manually with an invalid IANA zone name.
    #[inline]
    pub fn local_to_utc_micros(&self, local_micros: i64) -> i64 {
        self.try_local_to_utc_micros(local_micros)
            .expect("TimeZoneSpec::Iana must contain a valid IANA timezone name")
    }

    /// Format a UTC microsecond timestamp in this timezone as `"YYYY-MM-DD HH:MM:SS[.ffffff]"`.
    pub fn format_utc_micros(&self, utc_micros: i64, fsp: Option<u8>) -> Option<String> {
        let local_us = self.try_utc_to_local_micros(utc_micros).ok()?;
        let dt = DateTime::<Utc>::from_timestamp_micros(local_us)?;
        let (y, mo, d) = (dt.year(), dt.month(), dt.day());
        let (h, mi, s, us) = (dt.hour(), dt.minute(), dt.second(), dt.nanosecond() / 1000);
        Some(match fsp {
            Some(0) => format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}"),
            Some(p) if p <= 6 => {
                let v = us / 10u32.pow(6 - u32::from(p));
                let w = p as usize;
                format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{v:0w$}")
            }
            _ if us == 0 => format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}"),
            _ => format!("{y:04}-{mo:02}-{d:02} {h:02}:{mi:02}:{s:02}.{us:06}"),
        })
    }

    pub fn canonical_name(&self) -> String {
        match self {
            Self::Utc => "UTC".into(),
            Self::System => "SYSTEM".into(),
            Self::FixedOffset(secs) => {
                let sign = if *secs < 0 { '-' } else { '+' };
                let abs = secs.unsigned_abs();
                format!("{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60)
            }
            Self::Iana(name) => name.clone(),
        }
    }
}

/// Convert UTC epoch microseconds to local microseconds for `tz`.
#[inline]
pub fn utc_to_local_micros(utc_micros: i64, tz: &TimeZoneSpec) -> i64 {
    tz.utc_to_local_micros(utc_micros)
}

/// Convert local wall-clock microseconds to UTC epoch microseconds for `tz`.
#[inline]
pub fn local_to_utc_micros(local_micros: i64, tz: &TimeZoneSpec) -> i64 {
    tz.local_to_utc_micros(local_micros)
}

/// Convert a `NaiveDateTime` in `tz` to UTC microseconds, clamping spring-forward gaps.
#[inline]
pub fn naive_local_to_utc_micros(ndt: NaiveDateTime, tz: &TimeZoneSpec) -> DbResult<i64> {
    tz.try_local_to_utc_micros(ndt.and_utc().timestamp_micros())
}
