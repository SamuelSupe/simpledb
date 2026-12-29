use crate::error::{DbError, DbResult};
use chrono::{DateTime, Datelike, NaiveDate, TimeZone, Timelike, Utc, Weekday};
use serde::{Deserialize, Serialize};

/// MySQL session / expression timezone specification.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimeZoneSpec {
    /// UTC (`UTC`, `GMT`, `Etc/UTC`, `+00:00`, `SYSTEM`).
    #[default]
    Utc,
    /// Fixed offset from UTC in seconds (MySQL valid range: `-13:59..=+14:00`).
    FixedOffset(i32),
    /// Named IANA timezone (e.g. `Asia/Shanghai`, `America/New_York`, `Europe/London`).
    Iana(String),
}

#[derive(Clone, Copy)]
enum DstRule {
    None,
    /// US/Canada (2007+): 2nd Sunday of March 02:00 std -> 1st Sunday of November 02:00 dst (+1h).
    Us,
    /// EU/UK: last Sunday of March 01:00 UTC -> last Sunday of October 01:00 UTC (+1h).
    Eu,
    /// Australia (SE): 1st Sunday of October 02:00 std -> 1st Sunday of April 03:00 dst (+1h).
    Au,
}

#[derive(Clone, Copy)]
struct IanaEntry {
    canonical: &'static str,
    std_offset_secs: i32,
    dst_rule: DstRule,
}

fn lookup_iana(name: &str) -> Option<IanaEntry> {
    let h = |hrs: i32| hrs * 3600;
    let hm = |hrs: i32, mins: i32| hrs * 3600 + mins * 60;
    let e = |canonical, std_offset_secs, dst_rule| Some(IanaEntry { canonical, std_offset_secs, dst_rule });
    // Handle Etc/GMT+N / Etc/GMT-N (POSIX inverted sign: Etc/GMT+8 == -08:00, Etc/GMT-8 == +08:00)
    if let Some(rest) = name.strip_prefix("Etc/GMT").or_else(|| name.strip_prefix("etc/gmt")) {
        if rest.is_empty() || rest == "0" || rest == "+0" || rest == "-0" {
            return e("Etc/UTC", 0, DstRule::None);
        }
        if let Some(n_str) = rest.strip_prefix('+')
            && let Ok(n) = n_str.parse::<i32>()
            && (1..=12).contains(&n)
        {
            return e("Etc/GMT", -h(n), DstRule::None);
        }
        if let Some(n_str) = rest.strip_prefix('-')
            && let Ok(n) = n_str.parse::<i32>()
            && (1..=14).contains(&n)
        {
            return e("Etc/GMT", h(n), DstRule::None);
        }
    }
    match name.to_ascii_lowercase().as_str() {
        "utc" | "gmt" | "etc/utc" | "etc/uct" | "etc/universal" | "etc/greenwich" | "z" | "system" => {
            e("UTC", 0, DstRule::None)
        }
        // Asia (non-DST)
        "asia/shanghai" | "asia/chongqing" | "asia/harbin" | "asia/urumqi" | "prc" => {
            e("Asia/Shanghai", h(8), DstRule::None)
        }
        "asia/hong_kong" | "hongkong" => e("Asia/Hong_Kong", h(8), DstRule::None),
        "asia/taipei" | "roc" => e("Asia/Taipei", h(8), DstRule::None),
        "asia/singapore" | "singapore" => e("Asia/Singapore", h(8), DstRule::None),
        "asia/kuala_lumpur" => e("Asia/Kuala_Lumpur", h(8), DstRule::None),
        "asia/manila" => e("Asia/Manila", h(8), DstRule::None),
        "asia/tokyo" | "japan" => e("Asia/Tokyo", h(9), DstRule::None),
        "asia/seoul" | "rok" => e("Asia/Seoul", h(9), DstRule::None),
        "asia/kolkata" | "asia/calcutta" => e("Asia/Kolkata", hm(5, 30), DstRule::None),
        "asia/kathmandu" | "asia/katmandu" => e("Asia/Kathmandu", hm(5, 45), DstRule::None),
        "asia/bangkok" => e("Asia/Bangkok", h(7), DstRule::None),
        "asia/ho_chi_minh" | "asia/saigon" => e("Asia/Ho_Chi_Minh", h(7), DstRule::None),
        "asia/jakarta" => e("Asia/Jakarta", h(7), DstRule::None),
        "asia/dubai" => e("Asia/Dubai", h(4), DstRule::None),
        "asia/riyadh" => e("Asia/Riyadh", h(3), DstRule::None),
        "asia/karachi" => e("Asia/Karachi", h(5), DstRule::None),
        "asia/dhaka" => e("Asia/Dhaka", h(6), DstRule::None),
        // Europe
        "europe/london" | "gb" => e("Europe/London", 0, DstRule::Eu),
        "europe/dublin" => e("Europe/Dublin", 0, DstRule::Eu),
        "europe/lisbon" => e("Europe/Lisbon", 0, DstRule::Eu),
        "europe/paris" => e("Europe/Paris", h(1), DstRule::Eu),
        "europe/berlin" => e("Europe/Berlin", h(1), DstRule::Eu),
        "europe/amsterdam" => e("Europe/Amsterdam", h(1), DstRule::Eu),
        "europe/brussels" => e("Europe/Brussels", h(1), DstRule::Eu),
        "europe/madrid" => e("Europe/Madrid", h(1), DstRule::Eu),
        "europe/rome" => e("Europe/Rome", h(1), DstRule::Eu),
        "europe/vienna" => e("Europe/Vienna", h(1), DstRule::Eu),
        "europe/zurich" => e("Europe/Zurich", h(1), DstRule::Eu),
        "europe/warsaw" => e("Europe/Warsaw", h(1), DstRule::Eu),
        "europe/stockholm" => e("Europe/Stockholm", h(1), DstRule::Eu),
        "europe/prague" => e("Europe/Prague", h(1), DstRule::Eu),
        "cet" => e("CET", h(1), DstRule::Eu),
        "europe/athens" => e("Europe/Athens", h(2), DstRule::Eu),
        "europe/helsinki" => e("Europe/Helsinki", h(2), DstRule::Eu),
        "europe/bucharest" => e("Europe/Bucharest", h(2), DstRule::Eu),
        "eet" => e("EET", h(2), DstRule::Eu),
        "europe/moscow" => e("Europe/Moscow", h(3), DstRule::None),
        "europe/istanbul" | "asia/istanbul" | "turkey" => e("Europe/Istanbul", h(3), DstRule::None),
        // Americas
        "america/new_york" | "us/eastern" => e("America/New_York", -h(5), DstRule::Us),
        "america/toronto" => e("America/Toronto", -h(5), DstRule::Us),
        "america/chicago" | "us/central" => e("America/Chicago", -h(6), DstRule::Us),
        "america/denver" | "us/mountain" => e("America/Denver", -h(7), DstRule::Us),
        "america/los_angeles" | "us/pacific" => e("America/Los_Angeles", -h(8), DstRule::Us),
        "america/vancouver" => e("America/Vancouver", -h(8), DstRule::Us),
        "america/anchorage" | "us/alaska" => e("America/Anchorage", -h(9), DstRule::Us),
        "america/phoenix" | "us/arizona" => e("America/Phoenix", -h(7), DstRule::None),
        "pacific/honolulu" | "us/hawaii" => e("Pacific/Honolulu", -h(10), DstRule::None),
        "america/sao_paulo" => e("America/Sao_Paulo", -h(3), DstRule::None),
        "america/argentina/buenos_aires" | "america/buenos_aires" => {
            e("America/Argentina/Buenos_Aires", -h(3), DstRule::None)
        }
        "america/mexico_city" => e("America/Mexico_City", -h(6), DstRule::None),
        // Oceania
        "australia/sydney" => e("Australia/Sydney", h(10), DstRule::Au),
        "australia/melbourne" => e("Australia/Melbourne", h(10), DstRule::Au),
        "australia/brisbane" => e("Australia/Brisbane", h(10), DstRule::None),
        "australia/perth" => e("Australia/Perth", h(8), DstRule::None),
        _ => None,
    }
}

fn nth_sunday_of_month(year: i32, month: u32, nth: u32) -> Option<NaiveDate> {
    let first = NaiveDate::from_ymd_opt(year, month, 1)?;
    let offset = (7 + Weekday::Sun.num_days_from_monday() - first.weekday().num_days_from_monday()) % 7;
    let day = 1 + offset + (nth - 1) * 7;
    NaiveDate::from_ymd_opt(year, month, day)
}

fn last_sunday_of_month(year: i32, month: u32) -> Option<NaiveDate> {
    let next_first = if month == 12 {
        NaiveDate::from_ymd_opt(year + 1, 1, 1)?
    } else {
        NaiveDate::from_ymd_opt(year, month + 1, 1)?
    };
    let last = next_first.pred_opt()?;
    let back = (7 + last.weekday().num_days_from_monday() - Weekday::Sun.num_days_from_monday()) % 7;
    NaiveDate::from_ymd_opt(year, month, last.day() - back)
}

fn is_dst_at_utc(utc_secs: i64, std_offset_secs: i32, rule: DstRule) -> bool {
    if matches!(rule, DstRule::None) {
        return false;
    }
    let Some(dt) = Utc.timestamp_opt(utc_secs, 0).single() else {
        return false;
    };
    let year = dt.year();
    match rule {
        DstRule::None => false,
        DstRule::Us => {
            // 2nd Sunday of March 02:00 local std -> 1st Sunday of Nov 02:00 local dst (01:00 local std)
            let (Some(start_d), Some(end_d)) = (nth_sunday_of_month(year, 3, 2), nth_sunday_of_month(year, 11, 1)) else {
                return false;
            };
            let start_utc = start_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            let end_utc = end_d.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            utc_secs >= start_utc && utc_secs < end_utc
        }
        DstRule::Eu => {
            // Last Sunday of March 01:00 UTC -> Last Sunday of Oct 01:00 UTC
            let (Some(start_d), Some(end_d)) = (last_sunday_of_month(year, 3), last_sunday_of_month(year, 10)) else {
                return false;
            };
            let start_utc = start_d.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp();
            let end_utc = end_d.and_hms_opt(1, 0, 0).unwrap().and_utc().timestamp();
            utc_secs >= start_utc && utc_secs < end_utc
        }
        DstRule::Au => {
            // Southern hemisphere: DST in Jan..Apr (1st Sun Apr 03:00 dst = 02:00 std) and Oct (1st Sun Oct 02:00 std)..Dec
            let (Some(end_d), Some(start_d)) = (nth_sunday_of_month(year, 4, 1), nth_sunday_of_month(year, 10, 1)) else {
                return false;
            };
            let end_utc = end_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            let start_utc = start_d.and_hms_opt(2, 0, 0).unwrap().and_utc().timestamp() - i64::from(std_offset_secs);
            utc_secs < end_utc || utc_secs >= start_utc
        }
    }
}

/// Strictly parse a MySQL timezone specification (`SYSTEM`, `UTC`, `±HH:MM`, or supported IANA name).
/// Returns `DbError::UnknownTimeZone` (MySQL errno `1298 / HY000`) on invalid inputs.
pub fn parse_time_zone(raw: &str) -> DbResult<TimeZoneSpec> {
    let s = raw.trim().trim_matches(['\'', '"']);
    if s.is_empty() {
        return Err(DbError::UnknownTimeZone(raw.to_owned()));
    }
    if s.eq_ignore_ascii_case("SYSTEM")
        || s.eq_ignore_ascii_case("UTC")
        || s.eq_ignore_ascii_case("Etc/UTC")
        || s.eq_ignore_ascii_case("GMT")
    {
        return Ok(TimeZoneSpec::Utc);
    }
    // Numeric offset: `[+|-]H:MM` or `[+|-]HH:MM` within MySQL range `-13:59..=+14:00`
    if let Some(first) = s.as_bytes().first().copied()
        && (first == b'+' || first == b'-')
    {
        let neg = first == b'-';
        let rest = &s[1..];
        let Some((hs, ms)) = rest.split_once(':') else {
            return Err(DbError::UnknownTimeZone(raw.to_owned()));
        };
        if !(1..=2).contains(&hs.len())
            || ms.len() != 2
            || !hs.bytes().all(|b| b.is_ascii_digit())
            || !ms.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(DbError::UnknownTimeZone(raw.to_owned()));
        }
        let h: i32 = hs.parse().map_err(|_| DbError::UnknownTimeZone(raw.to_owned()))?;
        let m: i32 = ms.parse().map_err(|_| DbError::UnknownTimeZone(raw.to_owned()))?;
        if m >= 60 {
            return Err(DbError::UnknownTimeZone(raw.to_owned()));
        }
        let total = h * 3600 + m * 60;
        let signed = if neg { -total } else { total };
        // MySQL offset bounds: -13:59 (-50340s) ..= +14:00 (+50400s), and rejects `-00:00`.
        if (neg && total == 0) || !(-50_340..=50_400).contains(&signed) {
            return Err(DbError::UnknownTimeZone(raw.to_owned()));
        }
        return Ok(if signed == 0 {
            TimeZoneSpec::Utc
        } else {
            TimeZoneSpec::FixedOffset(signed)
        });
    }
    if let Some(entry) = lookup_iana(s) {
        if entry.canonical == "UTC" {
            return Ok(TimeZoneSpec::Utc);
        }
        if entry.canonical == "Etc/GMT" {
            return Ok(TimeZoneSpec::FixedOffset(entry.std_offset_secs));
        }
        return Ok(TimeZoneSpec::Iana(entry.canonical.to_owned()));
    }
    Err(DbError::UnknownTimeZone(raw.to_owned()))
}

impl TimeZoneSpec {
    pub fn parse(raw: &str) -> DbResult<Self> {
        parse_time_zone(raw)
    }

    /// UTC offset in seconds at the given UTC epoch microseconds.
    pub fn offset_secs_at_utc(&self, utc_micros: i64) -> i32 {
        match self {
            Self::Utc => 0,
            Self::FixedOffset(secs) => *secs,
            Self::Iana(name) => {
                let Some(entry) = lookup_iana(name) else {
                    return 0;
                };
                let utc_secs = utc_micros.div_euclid(1_000_000);
                if is_dst_at_utc(utc_secs, entry.std_offset_secs, entry.dst_rule) {
                    entry.std_offset_secs + 3600
                } else {
                    entry.std_offset_secs
                }
            }
        }
    }

    /// Convert UTC epoch microseconds to wall-clock local microseconds (as if represented on UTC epoch).
    #[inline]
    pub fn utc_to_local_micros(&self, utc_micros: i64) -> i64 {
        let off_us = i64::from(self.offset_secs_at_utc(utc_micros)) * 1_000_000;
        utc_micros.saturating_add(off_us)
    }

    /// Convert wall-clock local microseconds (represented on UTC epoch) to UTC epoch microseconds.
    #[inline]
    pub fn local_to_utc_micros(&self, local_micros: i64) -> i64 {
        match self {
            Self::Utc => local_micros,
            Self::FixedOffset(secs) => local_micros.saturating_sub(i64::from(*secs) * 1_000_000),
            Self::Iana(name) => {
                let Some(entry) = lookup_iana(name) else {
                    return local_micros;
                };
                // First guess using standard offset; if that instant is in DST, adjust by DST offset.
                let std_guess = local_micros.saturating_sub(i64::from(entry.std_offset_secs) * 1_000_000);
                if matches!(entry.dst_rule, DstRule::None) {
                    return std_guess;
                }
                let dst_guess = local_micros.saturating_sub(i64::from(entry.std_offset_secs + 3600) * 1_000_000);
                let dst_active = is_dst_at_utc(
                    dst_guess.div_euclid(1_000_000),
                    entry.std_offset_secs,
                    entry.dst_rule,
                );
                if dst_active { dst_guess } else { std_guess }
            }
        }
    }

    /// Format a UTC microsecond timestamp in this timezone as `"YYYY-MM-DD HH:MM:SS[.ffffff]"`.
    pub fn format_utc_micros(&self, utc_micros: i64, fsp: Option<u8>) -> Option<String> {
        let local_us = self.utc_to_local_micros(utc_micros);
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
